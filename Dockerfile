FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Shanghai

# Install ffmpeg (video/audio muxing for yt-dlp), gosu (PUID/PGID drop), and tzdata
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    gosu \
    tzdata \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --upgrade pip && pip install -r /app/requirements.txt

COPY app /app/app
COPY docker/entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh

VOLUME ["/downloads", "/data"]
EXPOSE 5000

ENTRYPOINT ["/entrypoint.sh"]
CMD ["python", "-m", "app.main"]
