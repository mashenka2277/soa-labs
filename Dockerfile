# Один образ для всіх мікросервісів; вибір сервісу — змінна SERVICE
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Залежності окремим шаром (кеш до зміни requirements.txt)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Код застосунку
COPY common ./common
COPY services ./services

# Користувач без прав root
RUN useradd --create-home appuser
USER appuser

# Запуск сервісу
EXPOSE 8000
ENV SERVICE=shipment
CMD ["sh", "-c", "exec uvicorn services.${SERVICE}.main:app --host 0.0.0.0 --port 8000"]
