//! Emits the node's status through the `metrics` facade (feature `metrics`), so the host
//! application's exporter picks them up. Names and labels match [`crate::status::prometheus`].

use crate::node::Node;
use std::sync::Arc;
use std::time::Duration;

#[expect(
    clippy::cast_precision_loss,
    reason = "gauges are f64: counts beyond 2^53 only lose precision"
)]
pub(crate) async fn task(node: Arc<Node>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let labels = [("node", node.node_id().to_string())];
    loop {
        tick.tick().await;
        let s = node.status();
        let k = &s.keyspace;
        metrics::gauge!("vkv_keys", &labels).set(k.keys as f64);
        metrics::gauge!("vkv_deleted_markers", &labels).set(k.deleted_markers as f64);
        metrics::gauge!("vkv_memory_bytes", &labels).set(k.memory_bytes as f64);
        metrics::counter!("vkv_keyspace_hits_total", &labels).absolute(k.hits);
        metrics::counter!("vkv_keyspace_misses_total", &labels).absolute(k.misses);
        metrics::counter!("vkv_expired_total", &labels).absolute(k.expired);
        metrics::counter!("vkv_evicted_total", &labels).absolute(k.evicted);
        for (reason, v) in [
            ("acked", k.deleted_gc_acked),
            ("limit", k.deleted_gc_limit),
            ("timeout", k.deleted_gc_timeout),
        ] {
            metrics::counter!("vkv_deleted_gc_total", "node" => node.node_id().to_string(), "reason" => reason).absolute(v);
        }
        metrics::gauge!("vkv_health_status", "node" => node.node_id().to_string(), "check" => "overall")
            .set(s.health.status.as_gauge());
        for c in &s.health.checks {
            metrics::gauge!("vkv_health_status", "node" => node.node_id().to_string(), "check" => c.name.clone())
                .set(c.status.as_gauge());
        }
        if let Some(t) = &s.transport {
            metrics::counter!("vkv_rekeys_total", &labels).absolute(t.rekeys);
            metrics::counter!("vkv_ktls_sessions_total", &labels).absolute(t.ktls_sessions);
            for (reason, n) in &t.handshake_failures {
                metrics::counter!("vkv_handshake_failures_total", "node" => node.node_id().to_string(), "reason" => reason.clone())
                    .absolute(*n);
            }
        }
    }
}
