ARG BUILD_FROM
FROM ${BUILD_FROM}

RUN apk add --no-cache python3 py3-pip
WORKDIR /app

COPY requirements.txt draftguard.py run.sh ./
RUN pip3 install --no-cache-dir --break-system-packages -r requirements.txt \
    && chmod +x /app/run.sh

CMD [ "/app/run.sh" ]
