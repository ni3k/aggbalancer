# Like/unlike example

This example wires the real aggbalancer pieces together:

- a real `ShardManager` on a one-node ring (local WAL + uploaded WAL objects);
- a local directory object store (`LocalStore`) that survives restarts;
- a plan compiled from SQL by `aggbalancer-sql`;
- an axum JSON API.

It is intentionally small. It is not a multi-node deployment and it does not
add another query language or storage engine.

## API

### `POST /likes`

```bash
curl -sS http://127.0.0.1:8080/likes \
  -H 'content-type: application/json' \
  -d '{"id":"e1","user_id":"alice","post_id":"p1","action":"like","ts":1700000700000}'
```

`id` is optional. When present it is an idempotency key inside a bounded
per-service window; a repeated id returns `200` with `"duplicate": true`
instead of applying the event again. A new event returns `202`.

`action` is exactly `"like"` or `"unlike"`. `ts` is event time in epoch
milliseconds. The service never replaces it with a wall clock.

### `GET /users/{user}/likes?minutes=25&post_id=...`

```bash
curl -sS 'http://127.0.0.1:8080/users/alice/likes?minutes=25'
curl -sS 'http://127.0.0.1:8080/users/alice/likes?minutes=25&post_id=p1'
```

Response:

```json
{
  "user_id": "alice",
  "from_ms": 1700000400000,
  "to_ms": 1700001900000,
  "post_id": null,
  "likes": 3,
  "unlikes": 1,
  "net_likes": 2,
  "by_post": [
    { "post_id": "p1", "likes": 2, "unlikes": 1, "net_likes": 1 }
  ]
}
```

The default window is 25 minutes. `post_id` is optional. `now=<epoch-ms>` is
also accepted for deterministic curl sessions/tests; otherwise the service
uses its injected clock (`SystemClock` in the binary).

### `GET /healthz`

```bash
curl -sS http://127.0.0.1:8080/healthz
# {"status":"ok"}
```

### Errors

Errors are always JSON, for example:

```json
{"error":"invalid input: action must be \"like\" or \"unlike\", got \"love\""}
```

Malformed JSON, unknown actions, empty ids/users/posts and bad query parameters
return HTTP 400. Storage/engine failures return HTTP 500.

## Running

```bash
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-example \
  cargo run -p aggbalancer-example-likes -- \
  --bind 127.0.0.1:8080 --data-dir ./data --wal-dir ./wal
```

`--node-id` and `--incarnation` are also available. Use a new incarnation for
every process start when reusing a data directory; the binary does this by
default.

## Window and read-path semantics

The SQL view is compiled from `src/service.rs`:

```sql
CREATE STREAM likes (
    user_id STRING,
    post_id STRING,
    action STRING,
    ts TIMESTAMP
);

CREATE VIEW likes_5m AS
SELECT user_id, post_id, action, count(*) AS n
FROM likes
GROUP BY user_id, post_id, action, TUMBLE(ts, INTERVAL '5' MINUTE);
```

The requested grouping is `user_id` + `action`. The example adds `post_id` to
the group key because a `ShardManager` executes exactly one plan and the API
must answer per-post questions from that same plan.

Reads query the shard manager, which merges closed-window result objects with
the engine's open windows. `like - unlike` is computed in the read path, not
stored as a counter.

Range bounds are rounded outwards to complete five-minute windows. A tumbling
window aggregate cannot split a window, so a range that starts or ends inside a
window includes all events in that window. Use `all_time_*` service helpers
when every event is wanted.

### Unlike before like

An unlike is stored as a normal event. If it arrives before a matching like,
the net contribution is negative (`-1`). A later like in the same or another
window brings the net back to zero. This is intentional: the example models
net likes, not a validated per-user toggle. A production application that wants
strict toggling should store the current per-(user, post) state and emit the
resulting action.

### Event-time order

The plan engine uses event time and a watermark. Events recorded out of order
past the allowed lateness (the compiled view has `allowed_lateness_ms = 0` in
this example) are dropped as late. Record events in non-decreasing `ts` order,
or give the plan a lateness budget, if out-of-order arrival is expected.

## Tests

```bash
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-example \
  cargo test -p aggbalancer-example-likes
```

The end-to-end tests use `LocalStore`, the real WAL upload/replay path, a
`FakeClock` for `now`, and explicit event timestamps. Scenarios include:

- alice: three likes + one unlike = net 2 all-time;
- events at T-40m, T-20m and T-5m: last-25-minute net is 2;
- user/post isolation;
- duplicate event ids counted once;
- unlike-before-like becomes negative and is then cancelled;
- events on both sides of a five-minute boundary;
- HTTP POST then GET under 25 minutes;
- local-store restart with acknowledged events still queryable;
- a mixed workload with an expected breakdown table.
