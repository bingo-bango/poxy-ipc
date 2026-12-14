FROM python:3-alpine

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    LISTEN_PORT=9091 \
    TCP_LISTEN_PORT=9092 \
    HIPC_OFF_DELAY=15 \
    MQTT_HOST=mosquitto \
    MQTT_PORT=1883

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proxy.py .

EXPOSE 9091 9092
CMD ["python3", "proxy.py"]