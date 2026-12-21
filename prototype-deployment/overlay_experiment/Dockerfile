FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/requirements.txt
COPY mqtt_protocol.py overlay_channels.py overlay_transport.py overlay_metrics.py overlay_report.py run_experiment.py /app/
COPY clientb/*.py /app/clientb/
COPY clientc/*.py /app/clientc/
ENTRYPOINT ["python", "run_experiment.py", "--brokers-file", "/brokers/brokers.txt", "--output", "/results", "--runtime-root", "/work"]
CMD ["--clients", "50", "--broker-limit", "20", "--relay-probability", "0.2", "--relay-broker-fraction", "0.5", "--topic-count", "1000", "--welcome-interval", "5", "--publisher-timeout", "60", "--stable-seconds", "60", "--timeout", "3600"]
