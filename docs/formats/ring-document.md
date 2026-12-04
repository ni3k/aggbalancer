# Ring document format

Key: `cluster/ring`. Stored as UTF-8 JSON. The `version` field is the cluster
epoch.

```json
{
  "version": 42,
  "shard_count": 4096,
  "members": [
    {"id": "n1", "address": "10.0.0.11:8080", "weight": 1.0, "state": "active", "incarnation": 3},
    {"id": "n3", "address": "10.0.0.13:8080", "weight": 2.0, "state": "active", "incarnation": 7}
  ],
  "rules": [
    {"match": {"tenant": "acme"}, "pin": {"nodes": ["n7", "n8", "n9"]}},
    {"match": {"tenant": "acme", "stream": "audit"}, "ack": "fsync"},
    {"match": {"node": "n3"}, "weight": 2.0},
    {"match": {"tenant": "globex"}, "autobalance": false}
  ],
  "overrides": {"17": "n8", "900": "n9"},
  "shard_pins": {"17": ["n7", "n8", "n9"]},
  "frozen_shards": [900],
  "balancer": {
    "max_moves_per_minute": 8,
    "shard_cooldown_secs": 600,
    "imbalance_tolerance": 0.15
  }
}
```

## Rules

- `version` increases by exactly one per successful update.
- `shard_count` is immutable for the life of the cluster.
- `members[].state`: `active` (candidate), `draining` (serves existing shards,
  receives none) or `dead` (serves nothing).
- `overrides` maps a shard to a node. An override is a *hint*: placement uses it
  only if the target is active and allowed by the rules.
- `shard_pins` is the materialized form of tenant pins. Placement sees shard ids,
  not tenants, so the coordinator resolves `pin` rules to the shards the tenant
  owns and records the allowed node set here. A shard listed here may only be
  placed on those nodes.
- `frozen_shards` is the materialized form of `autobalance: false` and active
  `reserve` rules. The balancer never moves these shards; an explicit operator
  override still wins.
- Exactly one action field per rule. Validation lives in `aggbalancer-rules`.
- `reserve.from` / `reserve.until` are RFC 3339 timestamps.

## Update protocol

1. Conditional GET `cluster/ring`, keeping the etag and body.
2. Compute the new document from the old one; `version' = version + 1`.
3. Put `cluster/ring-history/<version>` with the old body using `put_if_absent`.
   An existing history object is fine: every old version is recorded exactly once.
4. `put_if_match("cluster/ring", body', etag)`.
5. On precondition failure, re-read and retry from step 1. History may be written
   early by a loser; that is harmless because it only records the already-committed
   old version.

Operators and the balancer use the same path. The per-minute move cap and the
per-shard cooldown are enforced by the balancer before it builds the new document,
not by the object store.

## Rollback

Re-publish a historical body with a fresh `version` (never reuse a version).
Because placement is a pure function of the document, rollback is just another
compare-and-swap.

## Watch

Object stores do not push. Each node polls with a conditional GET every second
and keeps a local copy; work is triggered by `version` changes, not by the poll
itself.
