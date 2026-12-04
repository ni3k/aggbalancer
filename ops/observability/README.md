# aggbalancer observability stack

Prometheus + Grafana for a local `aggbalancerd`, provisioned from this
directory.

```sh
# Terminal 1: the daemon must be reachable from Docker.
cargo run -p aggbalancerd -- --bind 0.0.0.0:8080

# Terminal 2: the stack.
cd ops/observability
docker compose up -d
```

- Prometheus: <http://localhost:9090>
- Grafana: <http://localhost:3000> (default **admin / admin**)
- Scrape target: `host.docker.internal:8080`, job `aggbalancer`, every 5s
- Dashboard: `aggbalancer` / UID `aggbalancer-v0`, refresh 10s, last 1h

Override Grafana credentials with `GRAFANA_ADMIN_USER` and
`GRAFANA_ADMIN_PASSWORD`, or copy `.env.example` to `.env` before the first
start. Credentials are only applied when Grafana initializes its volume.

Stop with `docker compose down`; add `-v` to delete the Prometheus and Grafana
volumes too.

## Files

```
docker-compose.yml
prometheus/prometheus.yml
grafana/provisioning/datasources/prometheus.yml
grafana/provisioning/dashboards/aggbalancer.yml
grafana/dashboards/aggbalancer.json
validate.py
```

Validate the dashboard's metric names:

```sh
python3 ops/observability/validate.py
```

Full setup, scrape-target override, manual import and troubleshooting:
[docs/observability.md](../../docs/observability.md).
