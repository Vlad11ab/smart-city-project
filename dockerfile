FROM python:3.11-slim

RUN apt-get update && apt-get install -y iproute2 net-tools && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY publishers.py .
COPY direct_kafka.py .

CMD ["python", "publishers.py"]
