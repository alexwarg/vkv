# vkv Grafana dashboard

`vkv-dashboard.json` is an example dashboard for the Prometheus metrics of `Node::prometheus()`
(served at `GET /metrics` with the `http` feature). Import it in Grafana (Dashboards → New →
Import) and pick your Prometheus data source. All panels filter by the `cluster` and `node` labels.

Rows: health checks, keyspace (keys, memory, hit ratio, expiry, eviction, deletion markers),
Raft (leader, term, log and applied index, member lag), multi-master (link state, lag, frames,
drops, merges, stale peers) and persistence and transport (last save, unsaved changes, handshake
failures, rekeys).

## Trying it locally

`compose.yaml` runs Prometheus and Grafana with the data source and this dashboard provisioned;
the `metrics_demo` example runs nodes for them to scrape: two Raft clusters of three members
(`eu`, `us`) with multi-master between them and a steady load.

```sh
# from the repository root: the nodes, /metrics on 127.0.0.1:7481-7486 (until Ctrl-C)
cargo run -p vkv --features http --example metrics_demo

# in another shell
cd examples/grafana
docker compose up -d
```

Then open <http://localhost:3000>: the vkv dashboard is the home page (anonymous access as admin,
no login). Prometheus is on <http://localhost:9090> (Status → Targets shows the six nodes). The
containers use host networking and listen on 127.0.0.1 only.

To scrape your own nodes instead, change the targets in `prometheus.yml` and run
`docker compose restart prometheus`. `docker compose down` stops both.

Handshake failures are counted per reason and have no series until one happened: that panel
shows no data in the demo.
