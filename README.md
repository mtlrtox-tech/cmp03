# `mtlrtox-tech/cmp03` Monitoring Stack

Docker Compose observability stack tailored to **`https://github.com/mtlrtox-tech/cmp03`** and its reference log file **`HDFS_2k.log`**.

Includes **Prometheus**, **Alertmanager**, a zero-dependency **Python HDFS Log Exporter**, **Loki + Promtail**, **Node Exporter**, **cAdvisor**, and pre-provisioned **Grafana** dashboards.

## Quickstart

```bash
cd monitoring
cp .env.example .env
# Confirm HDFS_LOG_FILE_HOST_PATH points to ../HDFS_2k.log
docker compose up -d --build
```

| Service | Default URL | Purpose |
| --- | --- | --- |
| Grafana | http://localhost:3000 | Pre-provisioned `cmp03 / cmp03 HDFS Monitoring Overview` dashboard |
| Prometheus | http://localhost:9090 | Metrics TSDB, alert evaluation, target status |
| Alertmanager | http://localhost:9093 | Alert grouping, inhibition, webhook routing |
| HDFS Log Exporter | http://localhost:9108/metrics | Parses `HDFS_2k.log` into Prometheus metrics |
| Loki | http://localhost:3100/ready | Log storage & LogQL engine |
| Node Exporter | http://localhost:9100/metrics | Host CPU, memory, and filesystem metrics |
| cAdvisor | http://localhost:8080 | Container cgroup resource metrics |

## Local Validation Commands (run on host with Docker)

```bash
docker compose config
docker run --rm -v "$PWD/prometheus:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.55.1 check config /etc/prometheus/prometheus.yml
docker run --rm -v "$PWD/prometheus/alerts:/alerts:ro" --entrypoint promtool prom/prometheus:v2.55.1 check rules /alerts/*.yml
docker run --rm -v "$PWD/alertmanager:/etc/alertmanager:ro" --entrypoint amtool prom/alertmanager:v0.27.0 check-config /etc/alertmanager/alertmanager.yml
```
