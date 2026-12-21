#!/usr/bin/with-contenv bashio
set -e

python3 - <<'PY'
import json
from pathlib import Path

opts = json.loads(Path("/data/options.json").read_text(encoding="utf-8"))
rooms = json.loads(opts.get("rooms_json") or "{}")

cfg = {
    "ha_url": opts["ha_url"],
    "ha_token": opts["ha_token"],
    "ui_port": 8088,
    "poll_interval_sec": opts["poll_interval_sec"],
    "dry_run": opts["dry_run"],
    "outdoor_disable_temp": opts["outdoor_disable_temp"],
    "recover_delay_sec": opts["recover_delay_sec"],
    "alert_cooldown_sec": opts["alert_cooldown_sec"],
    "telegram": {"enabled": False, "bot_token": "", "chat_id": ""},
    "rooms": rooms,
}
Path("/app/config.json").write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
PY

exec python3 /app/draftguard.py
