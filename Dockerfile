FROM python:3.12-slim
WORKDIR /app
COPY relay.py /app/relay.py
ENV PYTHONUNBUFFERED=1 PORT=8080 DATA_DIR=/data
CMD ["python", "relay.py"]
