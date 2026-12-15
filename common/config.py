"""Налаштування сервісу зі змінних оточення."""
import os
import socket

# Ідентифікація сервісу
SERVICE_NAME = os.getenv("SERVICE", "unknown")
INSTANCE_ID = socket.gethostname()  # ім'я контейнера: репліка, що обробила запит

# Адреси інфраструктури
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://gateway")  # єдина точка входу для синхронних викликів

# CORS: дозволені origin через кому
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "https://cad.kpi.ua").split(",") if o.strip()]

# Спостережуваність
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")  # колектор трас (Jaeger)
CHAOS_DELAY_MS = int(os.getenv("CHAOS_DELAY_MS", "0") or 0)  # штучна затримка API для демо алертів, мс
