FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    BOT_DATA_FILE=/app/data/bot_data.json \
    SQLITE_DB_FILE=/app/data/bot_data.db \
    CUSTOM_THUMBS_DIR=/app/data/user_thumbs \
    VPN_DIR=/app/data/vpn

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg gcc libjpeg62-turbo-dev zlib1g-dev openvpn wireguard-tools iproute2 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

COPY . .
RUN mkdir -p /app/data

CMD ["python", "-u", "bot.py"]
