FROM python:3.11-slim

WORKDIR /app

# Pastikan output log langsung muncul di docker logs tanpa buffering
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .

CMD ["python", "consumer.py"]