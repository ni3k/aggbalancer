# Observability

A drop-in Prometheus + Grafana stack for a local `aggbalancerd`. The daemon
already exposes the v0 metric set on `GET /metrics`; this stack only scrapes and
visualizes it.

Everything lives under [`ops/observability`](../ops/observability):

| Path | Purpose |
|------|---------|
| `docker-compose.yml` | Prometheus and Grafana services, named volumes, host-gateway mapping |
| `prometheus/prometheus.yml` | 5s scrape of `host.docker.internal:8080`, job `aggbalancer` |
| `grafana/provisioning/datasources/prometheus.yml` | Default datasource named `prometheus`, UID `prometheus` |
| `grafana/provisioning/dashboards/aggbalancer.yml` | File provider for `/var/lib/grafana/dashboards` |
| `grafana/dashboards/aggbalancer.json` | Dashboard `aggbalancer` (UID `aggbalancer-v0`) |
| `validate.py` | Checks every dashboard metric name against the Rust sources |
| `.env.example` | Example Grafana credential overrides |

## Quick start

The daemon's default bind is `127.0.0.1:8080`, which is not reachable from a
Docker bridge network. For this stack, start it on all interfaces (or on the
Docker host gateway address) first:

```sh
# From the repository root. Adjust store/init flags to your local setup.
cargo run -p aggbalancerd -- --bind 0.0.0.0:8080
```

Then start the stack:

```sh
cd ops/observability
docker compose up -d
docker compose ps
```

Open:

- Prometheus: <http://localhost:9090> (targets: <http://localhost:9090/targets>)
- Grafana: <http://localhost:3000>

Grafana credentials default to **admin / admin**. Override them before the
first start:

```sh
GRAFANA_ADMIN_USER=ops GRAFANA_ADMIN_PASSWORD='change-me' docker compose up -d
```

Or copy `.env.example` to `.env` next to `docker-compose.yml` and edit it.
Changing the variables later does not reset an existing admin password because
Grafana stores it in `grafana-data`; use `docker compose down -v` to start over.

Stop and remove containers:

```sh
cd ops/observability
docker compose down       # keep Prometheus and Grafana volumes
docker compose down -v    # also delete scraped metrics and Grafana state
```

## Scrape target

`prometheus/prometheus.yml` scrapes:

```yaml
static_configs:
  - targets:
      - host.docker.internal:8080
    labels:
      instance: aggbalancer
```

`extra_hosts: ["host.docker.internal:host-gateway"]` in the compose file makes
that name work on Linux. The explicit `instance` label keeps the dashboard
stable even if the address changes; remove `labels.instance` if you would
rather see `host.docker.internal:8080` (the default `host:port` instance value).

To scrape a daemon that runs as an in-compose service instead, add that service
to `docker-compose.yml` (or use an existing `aggbalancerd` service) and change
the target:

```yaml
# prometheus/prometheus.yml
static_configs:
  - targets:
      - aggbalancerd:8080
    labels:
      instance: aggbalancerd
```

Then recreate Prometheus so the config is reloaded:

```sh
docker compose up -d prometheus
# or, without restarting the container:
curl -X POST http://localhost:9090/-/reload   # --web.enable-lifecycle is enabled
```

The in-compose service must listen on `0.0.0.0:8080` (or the container's
network interface), not only `127.0.0.1`.

## Dashboard

Grafana provisions `aggbalancer.json` automatically from
`/var/lib/grafana/dashboards`. It refreshes every 10s and defaults to the last
hour.

Template variables:

- `instance`: `label_values(up, instance)`, multi-select with `All`.
- `ack`: `label_values(aggbalancer_ack_latency_seconds_count, ack)`,
  multi-select with `All` (the two modes are `upload` and `fsync`).

Panels:

| Row | Panel | Prometheus expression shape |
|-----|-------|-----------------------------|
| Ingest | Events/s by result | `sum by (result) (rate(aggbalancer_ingest_events_total{...}[$__rate_interval]))` |
| Ingest | Batches/s by result | `sum by (result) (rate(aggbalancer_ingest_batches_total{...}[$__rate_interval]))` |
| Ack latency | p50/p95/p99 by ack | `histogram_quantile(q, sum by (le, ack) (rate(aggbalancer_ack_latency_seconds_bucket{...}[$__rate_interval])))` |
| Shards and placement | Shard state counts | `sum by (state) (aggbalancer_shard_state{...})` |
| Shards and placement | Upload lag | `max by (instance) (aggbalancer_upload_lag_seconds{...})` |
| Shards and placement | Imbalance ratio | `max by (instance) (aggbalancer_imbalance_ratio{...})` |
| Shards and placement | Desired nodes | `max by (instance) (aggbalancer_desired_nodes{...})` |
| Snapshots and replay | Snapshot size p95 | `histogram_quantile(0.95, sum by (le) (rate(aggbalancer_snapshot_bytes_bucket{...}[$__rate_interval])))` |
| Snapshots and replay | Snapshot duration p95 | `histogram_quantile(0.95, sum by (le) (rate(aggbalancer_snapshot_duration_seconds_bucket{...}[$__rate_interval])))` |
| Snapshots and replay | Replay duration p95 | `histogram_quantile(0.95, sum by (le) (rate(aggbalancer_replay_duration_seconds_bucket{...}[$__rate_interval])))` |
| Snapshots and replay | Replay records p95 | `histogram_quantile(0.95, sum by (le) (rate(aggbalancer_replay_records_bucket{...}[$__rate_interval])))` |
| Garbage collection | Reclaimed bytes/s | `sum(rate(aggbalancer_gc_bytes_reclaimed_total{...}[$__rate_interval]))` |
| Garbage collection | Reclaimed objects/s | `sum(rate(aggbalancer_gc_objects_reclaimed_total{...}[$__rate_interval]))` |
| Balancer | Moves/s proposed and applied | `sum(rate(aggbalancer_balancer_moves_proposed_total|..._applied_total{...}[$__rate_interval]))` |

The imbalance gauge uses absolute thresholds: green below `0.15`, yellow from
`0.15`, red from `0.3`. Upload lag turns yellow at 5s and red at 30s; snapshot
and replay durations use the same 5s/30s warning bands. Counter panels use
`rate`; gauges are read directly; histograms use `_bucket` with
`histogram_quantile`.

The metric names are defined in `crates/metrics/src/lib.rs` (the core v0 set)
and `bin/aggbalancerd/src/balancer.rs` (the two balancer move counters).

### Import the dashboard manually

Provisioning is the normal path, but the JSON is also importable:

1. Start Grafana and log in.
2. Ensure a Prometheus datasource with UID `prometheus` exists. The provisioned
   one already has that UID; in another Grafana instance, create a Prometheus
   datasource and set its UID to `prometheus` (or edit the datasource references
   in the JSON after import).
3. Go to **Dashboards -> New -> Import**, upload
   `ops/observability/grafana/dashboards/aggbalancer.json`, select the
   `prometheus` datasource, and import.

Edits made in the UI to the provisioned copy can be overwritten by the file
provider; edit the JSON in this repository for permanent changes.

## Validation

Validate dashboard metric references (standard library only):

```sh
python3 ops/observability/validate.py
```

It exits non-zero on malformed JSON, a missing dashboard, a missing Rust source,
or any `aggbalancer_*` name the dashboard references that is not defined in the
two Rust files. Histogram-derived `_bucket`, `_sum` and `_count` series are
resolved back to their declared base names.

Validate the Compose file:

```sh
docker compose -f ops/observability/docker-compose.yml config -q
```

Validate the remaining YAML with any YAML parser, for example:

```sh
python3 - <<'PY'
import pathlib, yaml
for path in pathlib.Path("ops/observability").rglob("*.yml"):
    yaml.safe_load(path.read_text())
    print("ok", path)
PY
```

## Troubleshooting

### Prometheus cannot reach the daemon

From the host:

```sh
curl -fsS http://127.0.0.1:8080/metrics | head
```

From inside the Prometheus container:

```sh
docker compose -f ops/observability/docker-compose.yml exec prometheus \
  wget -qO- http://host.docker.internal:8080/metrics | head
```

If the host check works but the container check does not:

- The daemon is probably bound to `127.0.0.1`. Restart it with
  `--bind 0.0.0.0:8080` (or `AGGBALANCER_BIND=0.0.0.0:8080`).
- Check the host firewall allows the Docker bridge/gateway to reach port 8080.
- Check `http://localhost:9090/targets`: the `aggbalancer` target should be
  `UP`. The error text on a down target names DNS, connection refused or
  timeout.
- On non-Linux Docker, `host.docker.internal` is normally built in; the
  `host-gateway` mapping is harmless.

### `/metrics` is unreachable or empty

- Confirm the daemon is running and `/healthz` responds:
  `curl -fsS http://127.0.0.1:8080/healthz`.
- Confirm `/metrics` returns Prometheus text:
  `curl -fsS http://127.0.0.1:8080/metrics | grep '^aggbalancer_'`.
- Check port conflicts and that `ports: ["9090:9090"]` / `["3000:3000"]` are not
  already in use.
- If you changed `prometheus/prometheus.yml`, reload Prometheus
  (`curl -X POST http://localhost:9090/-/reload`) or recreate the container.

### Ingest panels are empty

- The ingest result counters are initialized for `accepted`, `duplicate` and
  `rejected`, so after the first successful scrape they should render as zero
  even with no traffic. Completely missing series usually means the scrape is
  failing, not that there is no traffic.
- Rate queries need at least two samples. With a 5s scrape interval, wait about
  10-15s after starting or restarting Prometheus.
- Check that the dashboard's `instance` variable is `All` (or matches the
  target's instance label) and that the Prometheus target is `UP`.
- `accepted`, `duplicate` and `rejected` are exact lowercase label values; a
  custom query that filters on different casing returns nothing.
- Histogram quantiles (ack latency, snapshot/replay percentiles) stay blank
  until at least one observation exists. Generate traffic, take a snapshot, or
  recover a shard to populate them.
- Balancer move rates are zero until the balancer actually proposes moves.

### Grafana admin password does not change

The admin password is initialized only when Grafana first creates its database
in the `grafana-data` volume. Either remove the volume
(`docker compose down -v`, which also deletes scraped metrics) or change the
password from the Grafana UI / `grafana-cli`. The same applies to the admin
username.
