FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir confluent-kafka==2.6.0 requests==2.32.3 numpy==1.26.4
WORKDIR /app
ENV PYTHONUNBUFFERED=1
