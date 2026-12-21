from __future__ import annotations

import html
import json
import logging
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("draftguard")


class RoomState(str, Enum):
    CLOSED = "CLOSED"
    DEBOUNCE = "DEBOUNCE"
    VENTING_SOFT = "VENTING_SOFT"
    ALERT_LONG = "ALERT_LONG"
    RECOVERING = "RECOVERING"


@dataclass
class ClimateSnapshot:
    hvac_mode: str
    temperature: float | None


@dataclass
class RoomRuntime:
    name: str
    state: RoomState = RoomState.CLOSED
    state_since: float = field(default_factory=time.time)
    window_open_since: float | None = None
    window_closed_at: float | None = None
    session_id: int | None = None
    temp_in_start: float | None = None
    temp_out_start: float | None = None
    energy_kwh_acc: float = 0.0
    last_tick_ts: float | None = None
    last_alert_ts: float = 0.0
    manual_override: bool = False
    last_error: str | None = None
    saved_climates: dict[str, ClimateSnapshot] = field(default_factory=dict)
    expected_temperatures: dict[str, float | None] = field(default_factory=dict)


class Storage:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        self._init_schema()

    def _init_schema(self) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vent_sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    room TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    ended_at TEXT,
                    duration_sec INTEGER DEFAULT 0,
                    temp_in_start REAL,
                    temp_out_start REAL,
                    energy_kwh REAL DEFAULT 0.0,
                    cost_eur REAL DEFAULT 0.0,
                    dry_run INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'open'
                )
                """
            )

    def open_session(
        self,
        room: str,
        temp_in: float | None,
        temp_out: float | None,
        dry_run: bool,
    ) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self.lock, self.conn:
            cur = self.conn.execute(
                """
                INSERT INTO vent_sessions
                    (room, started_at, temp_in_start, temp_out_start, dry_run, status)
                VALUES (?, ?, ?, ?, ?, 'open')
                """,
                (room, now, temp_in, temp_out, int(dry_run)),
            )
            return int(cur.lastrowid)

    def update_session_energy(
        self,
        session_id: int,
        duration_sec: int,
        energy_kwh: float,
        cost_eur: float,
    ) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                """
                UPDATE vent_sessions
                   SET duration_sec = ?, energy_kwh = ?, cost_eur = ?
                 WHERE id = ?
                """,
                (duration_sec, round(energy_kwh, 5), round(cost_eur, 4), session_id),
            )

    def close_session(
        self,
        session_id: int,
        duration_sec: int,
        energy_kwh: float,
        cost_eur: float,
        status: str = "completed",
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self.lock, self.conn:
            self.conn.execute(
                """
                UPDATE vent_sessions
                   SET ended_at = ?, duration_sec = ?, energy_kwh = ?, cost_eur = ?, status = ?
                 WHERE id = ?
                """,
                (
                    now,
                    duration_sec,
                    round(energy_kwh, 5),
                    round(cost_eur, 4),
                    status,
                    session_id,
                ),
            )

    def recent_sessions(self, limit: int = 12) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT id, room, started_at, ended_at, duration_sec,
                       energy_kwh, cost_eur, dry_run, status
                  FROM vent_sessions
                 ORDER BY id DESC
                 LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]


class HAClient:
    def __init__(self, base_url: str, token: str, timeout: int = 10) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            }
        )

    def get_state(self, entity_id: str) -> dict[str, Any] | None:
        try:
            resp = self.session.get(
                f"{self.base_url}/api/states/{entity_id}",
                timeout=self.timeout,
            )
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            log.warning("HA GET failed for %s: %s", entity_id, exc)
            raise

    def set_climate_temperature(self, entity_id: str, temperature: float) -> None:
        self.session.post(
            f"{self.base_url}/api/services/climate/set_temperature",
            json={"entity_id": entity_id, "temperature": temperature},
            timeout=self.timeout,
        ).raise_for_status()

    def set_hvac_mode(self, entity_id: str, hvac_mode: str) -> None:
        self.session.post(
            f"{self.base_url}/api/services/climate/set_hvac_mode",
            json={"entity_id": entity_id, "hvac_mode": hvac_mode},
            timeout=self.timeout,
        ).raise_for_status()

    def push_sensor(
        self, entity_id: str, state: Any, attributes: dict[str, Any]
    ) -> None:
        try:
            self.session.post(
                f"{self.base_url}/api/states/{entity_id}",
                json={"state": state, "attributes": attributes},
                timeout=self.timeout,
            ).raise_for_status()
        except requests.RequestException as exc:
            log.warning("HA push failed for %s: %s", entity_id, exc)


DASHBOARD_HTML = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>DraftGuard — Круги комнат</title>
  <style>
    :root {
      --bg: #0b101b;
      --panel: rgba(18, 26, 42, 0.88);
      --border: rgba(148, 163, 184, 0.18);
      --text: #e2e8f0;
      --muted: #94a3b8;
      --closed: #22c55e;
      --debounce: #38bdf8;
      --vent: #f59e0b;
      --alert: #ef4444;
      --recover: #a855f7;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 28px;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: radial-gradient(circle at top, #132038, var(--bg) 65%);
      color: var(--text);
    }
    .top {
      max-width: 1080px;
      margin: 0 auto 24px;
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      justify-content: space-between;
      align-items: center;
    }
    .badge {
      padding: 6px 12px;
      border-radius: 999px;
      background: var(--panel);
      border: 1px solid var(--border);
      font-size: 13px;
      color: var(--muted);
    }
    .grid {
      max-width: 1080px;
      margin: 0 auto 28px;
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 20px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 20px;
      padding: 24px;
      display: flex;
      flex-direction: column;
      align-items: center;
      gap: 14px;
      box-shadow: 0 14px 36px rgba(0, 0, 0, 0.35);
    }
    .ring {
      width: 152px;
      height: 152px;
      border-radius: 50%;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      border: 6px solid var(--closed);
      box-shadow: 0 0 28px rgba(34, 197, 94, 0.22);
      transition: border-color 0.25s, box-shadow 0.25s;
    }
    .ring[data-state="DEBOUNCE"] { border-color: var(--debounce); box-shadow: 0 0 28px rgba(56, 189, 248, 0.25); }
    .ring[data-state="VENTING_SOFT"] { border-color: var(--vent); box-shadow: 0 0 28px rgba(245, 158, 11, 0.28); }
    .ring[data-state="ALERT_LONG"] { border-color: var(--alert); box-shadow: 0 0 32px rgba(239, 68, 68, 0.35); }
    .ring[data-state="RECOVERING"] { border-color: var(--recover); box-shadow: 0 0 28px rgba(168, 85, 247, 0.28); }
    .state { font-size: 13px; font-weight: 700; letter-spacing: 0.06em; }
    .kwh { font-size: 22px; font-weight: 700; margin-top: 4px; }
    .room { font-size: 18px; font-weight: 600; }
    .meta { font-size: 12px; color: var(--muted); text-align: center; min-height: 16px; }
    .err { color: #fca5a5; }
    .hist {
      max-width: 1080px;
      margin: 0 auto;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 18px 20px;
    }
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th, td { padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: left; }
    th { color: var(--muted); font-weight: 600; }
  </style>
</head>
<body>
  <div class="top">
    <div>
      <h1 style="margin:0;font-size:24px;">DraftGuard</h1>
      <div id="haInfo" class="badge" style="margin-top:8px;">Загрузка...</div>
    </div>
    <div id="modeBadge" class="badge">DRY_RUN</div>
  </div>
  <div id="rooms" class="grid"></div>
  <div class="hist">
    <h2 style="margin:0 0 12px;font-size:16px;">Последние сессии (SQLite)</h2>
    <table>
      <thead>
        <tr><th>ID</th><th>Комната</th><th>Статус</th><th>Длит., с</th><th>кВт·ч</th><th>EUR</th></tr>
      </thead>
      <tbody id="sessions"></tbody>
    </table>
  </div>
  <script>
    async function refresh() {
      try {
        const res = await fetch('/api/status', { cache: 'no-store' });
        const data = await res.json();
        document.getElementById('modeBadge').textContent = data.dry_run ? 'DRY_RUN: ON' : 'LIVE: ON';
        document.getElementById('haInfo').textContent = 'HA: ' + data.ha_url + ' · обновлено ' + new Date().toLocaleTimeString();

        const roomsEl = document.getElementById('rooms');
        roomsEl.innerHTML = data.rooms.map(r => `
          <div class="card">
            <div class="room">${r.name}</div>
            <div class="ring" data-state="${r.state}">
              <div class="state">${r.state}</div>
              <div class="kwh">${Number(r.energy_kwh_acc).toFixed(3)}</div>
              <div style="font-size:11px;color:var(--muted);">кВт·ч</div>
            </div>
            <div class="meta ${r.last_error ? 'err' : ''}">${r.last_error ? r.last_error : (r.manual_override ? 'Ручной режим TRV' : 'Ок')}</div>
          </div>
        `).join('');

        const body = document.getElementById('sessions');
        body.innerHTML = data.sessions.map(s => `
          <tr>
            <td>${s.id}</td>
            <td>${s.room}</td>
            <td>${s.status}</td>
            <td>${s.duration_sec}</td>
            <td>${Number(s.energy_kwh).toFixed(4)}</td>
            <td>${Number(s.cost_eur).toFixed(3)}</td>
          </tr>
        `).join('') || '<tr><td colspan="6" style="color:var(--muted);">Пока нет сессий</td></tr>';
      } catch (e) {
        document.getElementById('haInfo').textContent = 'Ошибка обновления статуса';
      }
    }
    refresh();
    setInterval(refresh, 5000);
  </script>
</body>
</html>
"""


class DraftGuardService:
    def __init__(self, cfg: dict[str, Any], db_path: Path) -> None:
        self.cfg = cfg
        self.dry_run = bool(cfg.get("dry_run", True))
        self.ha = HAClient(cfg["ha_url"], cfg["ha_token"])
        self.storage = Storage(db_path)
        self.lock = threading.Lock()
        self.rooms: dict[str, RoomRuntime] = {
            name: RoomRuntime(name=name) for name in cfg.get("rooms", {})
        }

    @staticmethod
    def _parse_float(state_obj: dict[str, Any] | None) -> float | None:
        if not state_obj:
            return None
        try:
            return float(state_obj.get("state"))
        except (TypeError, ValueError):
            return None

    def _notify_telegram(self, text: str) -> None:
        tg = self.cfg.get("telegram", {})
        if not tg.get("enabled"):
            return
        try:
            requests.post(
                f"https://api.telegram.org/bot{tg['bot_token']}/sendMessage",
                json={"chat_id": tg["chat_id"], "text": text},
                timeout=10,
            ).raise_for_status()
        except requests.RequestException as exc:
            log.warning("Telegram send failed: %s", exc)

    def _transition(self, rt: RoomRuntime, new_state: RoomState, now: float) -> None:
        if rt.state != new_state:
            log.info("Room %s: %s -> %s", rt.name, rt.state.value, new_state.value)
            rt.state = new_state
            rt.state_since = now

    def _safe_get_state(self, rt: RoomRuntime, entity_id: str) -> dict[str, Any] | None:
        try:
            st = self.ha.get_state(entity_id)
            rt.last_error = None
            return st
        except requests.RequestException as exc:
            rt.last_error = f"HA недоступен ({entity_id})"
            return None

    def _save_and_lower_climates(
        self, rt: RoomRuntime, room_cfg: dict[str, Any]
    ) -> None:
        target_temp = float(room_cfg.get("vent_target_temp", 12.0))
        rt.saved_climates.clear()
        rt.expected_temperatures.clear()

        for ent in room_cfg.get("climates", []):
            st = self._safe_get_state(rt, ent)
            if not st:
                continue
            hvac_mode = str(st.get("state", "heat"))
            attrs = st.get("attributes", {})
            cur_temp = attrs.get("temperature")
            cur_temp_f = float(cur_temp) if cur_temp is not None else None
            rt.saved_climates[ent] = ClimateSnapshot(
                hvac_mode=hvac_mode, temperature=cur_temp_f
            )

            new_target = (
                min(cur_temp_f, target_temp)
                if cur_temp_f is not None
                else target_temp
            )
            rt.expected_temperatures[ent] = new_target

            if self.dry_run:
                log.info(
                    "[DRY_RUN] Would lower %s (was %s/%.1f) -> %.1f",
                    ent,
                    hvac_mode,
                    cur_temp_f or 0.0,
                    new_target,
                )
            else:
                self.ha.set_climate_temperature(ent, new_target)

    def _restore_climates(self, rt: RoomRuntime) -> None:
        if rt.manual_override:
            log.info("Room %s: manual override active, skip restore", rt.name)
            return

        for ent, snap in rt.saved_climates.items():
            if self.dry_run:
                log.info(
                    "[DRY_RUN] Would restore %s -> %s / %s",
                    ent,
                    snap.hvac_mode,
                    snap.temperature,
                )
                continue
            self.ha.set_hvac_mode(ent, snap.hvac_mode)
            if snap.temperature is not None:
                self.ha.set_climate_temperature(ent, snap.temperature)

        rt.saved_climates.clear()
        rt.expected_temperatures.clear()

    def _detect_manual_override(
        self, rt: RoomRuntime, room_cfg: dict[str, Any]
    ) -> None:
        if self.dry_run or rt.manual_override or not rt.expected_temperatures:
            return
        for ent, expected in rt.expected_temperatures.items():
            if expected is None:
                continue
            st = self._safe_get_state(rt, ent)
            if not st:
                continue
            actual = st.get("attributes", {}).get("temperature")
            if actual is not None and abs(float(actual) - expected) >= 0.6:
                rt.manual_override = True
                log.info(
                    "Room %s: detected manual TRV override on %s (%.1f vs %.1f)",
                    rt.name,
                    ent,
                    float(actual),
                    expected,
                )
                break

    def _accumulate_loss(
        self,
        rt: RoomRuntime,
        room_cfg: dict[str, Any],
        temp_in: float | None,
        temp_out: float | None,
        now: float,
    ) -> None:
        if rt.last_tick_ts is None:
            rt.last_tick_ts = now
            return
        dt_hours = max(0.0, (now - rt.last_tick_ts) / 3600.0)
        rt.last_tick_ts = now

        if temp_in is None or temp_out is None or rt.session_id is None:
            return

        delta_t = max(0.0, temp_in - temp_out)
        k_w_per_c = float(room_cfg.get("loss_k_w_per_c", 25.0))
        mult = float(room_cfg.get("vent_multiplier", 1.2))
        power_kw = (k_w_per_c * delta_t * mult) / 1000.0
        rt.energy_kwh_acc += power_kw * dt_hours

        duration_sec = int(now - (rt.window_open_since or now))
        price = float(room_cfg.get("energy_price_eur_kwh", 0.35))
        cost_eur = rt.energy_kwh_acc * price
        self.storage.update_session_energy(
            rt.session_id, duration_sec, rt.energy_kwh_acc, cost_eur
        )

    def tick_room(self, name: str, room_cfg: dict[str, Any], now: float) -> None:
        rt = self.rooms[name]

        windows_open = any(
            (st := self._safe_get_state(rt, w)) is not None and st.get("state") == "on"
            for w in room_cfg.get("windows", [])
        )
        temp_in = self._parse_float(self._safe_get_state(rt, room_cfg["indoor_temp"]))
        temp_out = self._parse_float(self._safe_get_state(rt, room_cfg["outdoor_temp"]))

        heating_season = (
            temp_out is None
            or temp_out < float(self.cfg.get("outdoor_disable_temp", 18.0))
        )

        debounce_sec = int(room_cfg.get("debounce_sec", 45))
        warn_after_sec = int(room_cfg.get("warn_after_min", 15)) * 60
        recover_delay_sec = int(self.cfg.get("recover_delay_sec", 90))
        cooldown_sec = int(self.cfg.get("alert_cooldown_sec", 900))

        with self.lock:
            if rt.state == RoomState.CLOSED:
                if windows_open and heating_season:
                    rt.window_open_since = now
                    rt.manual_override = False
                    self._transition(rt, RoomState.DEBOUNCE, now)

            elif rt.state == RoomState.DEBOUNCE:
                if not windows_open:
                    rt.window_open_since = None
                    self._transition(rt, RoomState.CLOSED, now)
                elif now - rt.state_since >= debounce_sec:
                    rt.temp_in_start = temp_in
                    rt.temp_out_start = temp_out
                    rt.energy_kwh_acc = 0.0
                    rt.last_tick_ts = now
                    rt.session_id = self.storage.open_session(
                        name, temp_in, temp_out, self.dry_run
                    )
                    self._save_and_lower_climates(rt, room_cfg)
                    self._transition(rt, RoomState.VENTING_SOFT, now)

            elif rt.state in (RoomState.VENTING_SOFT, RoomState.ALERT_LONG):
                self._detect_manual_override(rt, room_cfg)
                self._accumulate_loss(rt, room_cfg, temp_in, temp_out, now)

                if not windows_open:
                    rt.window_closed_at = now
                    self._transition(rt, RoomState.RECOVERING, now)
                elif (
                    rt.state == RoomState.VENTING_SOFT
                    and now - (rt.window_open_since or now) >= warn_after_sec
                ):
                    self._transition(rt, RoomState.ALERT_LONG, now)

                if rt.state == RoomState.ALERT_LONG and now - rt.last_alert_ts >= cooldown_sec:
                    rt.last_alert_ts = now
                    mins = int((now - (rt.window_open_since or now)) / 60)
                    delta = (
                        f"{(temp_in - temp_out):.1f}°C"
                        if temp_in is not None and temp_out is not None
                        else "н/д"
                    )
                    self._notify_telegram(
                        f"{name}: окно открыто {mins} мин, ΔT {delta}, "
                        f"~{rt.energy_kwh_acc:.2f} кВт·ч"
                    )

            elif rt.state == RoomState.RECOVERING:
                if windows_open:
                    rt.window_closed_at = None
                    rt.last_tick_ts = now
                    self._transition(rt, RoomState.VENTING_SOFT, now)
                elif now - (rt.window_closed_at or now) >= recover_delay_sec:
                    self._restore_climates(rt)
                    duration_sec = int(now - (rt.window_open_since or now))
                    price = float(room_cfg.get("energy_price_eur_kwh", 0.35))
                    if rt.session_id is not None:
                        self.storage.close_session(
                            rt.session_id,
                            duration_sec,
                            rt.energy_kwh_acc,
                            rt.energy_kwh_acc * price,
                        )
                    rt.session_id = None
                    rt.window_open_since = None
                    rt.window_closed_at = None
                    rt.last_tick_ts = None
                    self._transition(rt, RoomState.CLOSED, now)

            state_val = rt.state.value
            acc_val = round(rt.energy_kwh_acc, 3)
            override_val = rt.manual_override

        self.ha.push_sensor(
            f"sensor.draftguard_{name}_state",
            state_val,
            {
                "friendly_name": f"DraftGuard {name}",
                "session_kwh": acc_val,
                "manual_override": override_val,
                "dry_run": self.dry_run,
            },
        )

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            rooms_data = [
                {
                    "name": html.escape(rt.name),
                    "state": rt.state.value,
                    "energy_kwh_acc": rt.energy_kwh_acc,
                    "manual_override": rt.manual_override,
                    "last_error": html.escape(rt.last_error) if rt.last_error else None,
                }
                for rt in self.rooms.values()
            ]
        return {
            "ha_url": self.cfg.get("ha_url", ""),
            "dry_run": self.dry_run,
            "rooms": rooms_data,
            "sessions": self.storage.recent_sessions(12),
        }

    def start_ui_server(self) -> None:
        port = int(self.cfg.get("ui_port", 8088))
        service = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/api/status":
                    payload = json.dumps(service.snapshot(), ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return

                payload = DASHBOARD_HTML.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: Any) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        log.info("DraftGuard UI listening on http://127.0.0.1:%d", port)

    def run_forever(self) -> None:
        self.start_ui_server()
        interval = int(self.cfg.get("poll_interval_sec", 15))
        log.info("DraftGuard started (dry_run=%s)", self.dry_run)
        while True:
            now = time.time()
            for name, room_cfg in self.cfg.get("rooms", {}).items():
                try:
                    self.tick_room(name, room_cfg, now)
                except Exception as exc:
                    log.exception("Error ticking room %s: %s", name, exc)
            time.sleep(interval)


def main() -> None:
    base = Path(__file__).resolve().parent
    cfg = json.loads((base / "config.json").read_text(encoding="utf-8"))
    service = DraftGuardService(cfg, base / "draftguard.db")
    service.run_forever()


if __name__ == "__main__":
    main()
