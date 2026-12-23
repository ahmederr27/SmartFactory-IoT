FROM python:3.11.9-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common common
COPY producer producer
COPY consumer consumer
COPY aggregation aggregation
COPY backend backend
COPY database database
COPY machine_learning machine_learning
COPY scripts scripts
COPY tests tests
