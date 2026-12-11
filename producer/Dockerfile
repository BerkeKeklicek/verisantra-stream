FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY vs_producer ./vs_producer
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "vs_producer.live"]
