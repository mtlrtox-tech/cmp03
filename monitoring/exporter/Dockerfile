FROM python:3.12-alpine

WORKDIR /app
COPY hdfs_log_exporter.py /app/hdfs_log_exporter.py

ENV HDFS_LOG_PATH=/data/HDFS_2k.log \
    EXPORTER_PORT=9108 \
    SCRAPE_INTERVAL_SECONDS=15 \
    WATCH_MODE=true

EXPOSE 9108

USER 65534:65534

CMD ["python3", "/app/hdfs_log_exporter.py"]
