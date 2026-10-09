# vkv Grafana dashboard

`vkv-dashboard.json` is an example dashboard for the Prometheus metrics of `Node::prometheus()`
(served at `GET /metrics` with the `http` feature). Import it in Grafana (Dashboards → New →
Import) and pick your Prometheus data source. All panels filter by the `cluster` and `node` labels.

Rows: health checks, keyspace (keys, memory, hit ratio, expiry, eviction, deletion markers),
Raft (leader, term, log and applied index, member lag), multi-master (link state, lag, frames,
drops, merges, stale peers) and persistence and transport (last save, unsaved changes, handshake
failures, rekeys).
