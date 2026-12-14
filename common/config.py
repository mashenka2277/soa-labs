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
