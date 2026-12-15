FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY broker_benchmark/requirements.txt /app/broker_benchmark/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/broker_benchmark/requirements.txt
COPY clientb/tga_generator.py /app/clientb/tga_generator.py
COPY broker_benchmark /app/broker_benchmark
ENTRYPOINT ["python", "-m", "broker_benchmark"]
CMD ["--brokers-file", "/brokers/brokers.txt", "--all-brokers", "--broker-workers", "100", "--connection-threads", "256", "--connection-failure-limit", "10", "--timeout", "10", "--output", "/results", "--runtime-root", "/results"]
