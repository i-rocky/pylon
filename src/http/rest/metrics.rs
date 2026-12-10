use crate::cluster::bridge::ClusterMetrics;
use crate::http::rest::ratelimit::RestRateLimitedCounts;
use crate::server::router::AppState;
use crate::transport::percore_metrics_snapshot;
use crate::webhook::WebhookMetrics;
use axum::extract::State;
use axum::http::{header, HeaderValue};
use axum::response::IntoResponse;
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::Arc;

fn escape_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

pub struct AppMetrics {
    pub connections: u64,
    pub channels_occupied: u64,
    pub subscriptions: u64,
}

pub struct MetricsSnapshot {
    pub apps: HashMap<String, AppMetrics>,
    pub saturation: Option<bool>,
    pub percore: Option<crate::transport::PercoreMetricsSnapshot>,
    pub webhook: Option<Arc<WebhookMetrics>>,
    pub webhook_queue_depth: Option<u64>,
    pub cluster: Option<Arc<ClusterMetrics>>,
    pub rest_rate_limited: RestRateLimitedCounts,
    pub app_store_up: bool,
}

pub fn encode(snapshot: &MetricsSnapshot) -> String {
    let mut out = String::new();

    out.push_str("# HELP pylon_up Pylon process is up (liveness/scrape check)\n");
    out.push_str("# TYPE pylon_up gauge\n");
    out.push_str("pylon_up 1\n");

    out.push_str(
        "# HELP pylon_app_store_up App store reachable at the last probe (1 = up, 0 = down)\n",
    );
    out.push_str("# TYPE pylon_app_store_up gauge\n");
    let _ = writeln!(
        out,
        "pylon_app_store_up {}",
        if snapshot.app_store_up { 1 } else { 0 }
    );

    if let Some(sat) = snapshot.saturation {
        out.push_str(
            "# HELP pylon_saturation_flag Broadcast pipeline saturation (1 = saturated)\n",
        );
        out.push_str("# TYPE pylon_saturation_flag gauge\n");
        let _ = writeln!(out, "pylon_saturation_flag {}", if sat { 1 } else { 0 });
    }

    out.push_str("# HELP pylon_rest_rate_limited_total REST requests rejected with 429 by scope\n");
    out.push_str("# TYPE pylon_rest_rate_limited_total counter\n");
    let _ = writeln!(
        out,
        "pylon_rest_rate_limited_total{{scope=\"node\"}} {}",
        snapshot.rest_rate_limited.node
    );
    let _ = writeln!(
        out,
        "pylon_rest_rate_limited_total{{scope=\"app_events\"}} {}",
        snapshot.rest_rate_limited.app_events
    );
    let _ = writeln!(
        out,
        "pylon_rest_rate_limited_total{{scope=\"app_reads\"}} {}",
        snapshot.rest_rate_limited.app_reads
    );

    let mut app_ids: Vec<&String> = snapshot.apps.keys().collect();
    app_ids.sort();

    if !app_ids.is_empty() {
        out.push_str("# HELP pylon_connections Number of live WebSocket connections per app\n");
        out.push_str("# TYPE pylon_connections gauge\n");
        for app_id in &app_ids {
            let m = &snapshot.apps[*app_id];
            let _ = writeln!(
                out,
                "pylon_connections{{app=\"{}\"}} {}",
                escape_label(app_id),
                m.connections
            );
        }

        out.push_str("# HELP pylon_channels_occupied Number of occupied channels per app\n");
        out.push_str("# TYPE pylon_channels_occupied gauge\n");
        for app_id in &app_ids {
            let m = &snapshot.apps[*app_id];
            let _ = writeln!(
                out,
                "pylon_channels_occupied{{app=\"{}\"}} {}",
                escape_label(app_id),
                m.channels_occupied
            );
        }

        out.push_str("# HELP pylon_subscriptions Total channel subscriptions per app\n");
        out.push_str("# TYPE pylon_subscriptions gauge\n");
        for app_id in &app_ids {
            let m = &snapshot.apps[*app_id];
            let _ = writeln!(
                out,
                "pylon_subscriptions{{app=\"{}\"}} {}",
                escape_label(app_id),
                m.subscriptions
            );
        }
    }

    if let Some(ref pc) = snapshot.percore {
        out.push_str("# HELP pylon_broadcast_dropped_total Broadcasts dropped due to full worker hand-off channel (cumulative)\n");
        out.push_str("# TYPE pylon_broadcast_dropped_total counter\n");
        for (i, &dropped) in pc.dropped.iter().enumerate() {
            let _ = writeln!(
                out,
                "pylon_broadcast_dropped_total{{worker=\"{i}\"}} {dropped}"
            );
        }

        out.push_str("# HELP pylon_inflight_bytes Bytes queued in per-worker outbound buffers\n");
        out.push_str("# TYPE pylon_inflight_bytes gauge\n");
        for (i, &inflight) in pc.inflight.iter().enumerate() {
            let _ = writeln!(out, "pylon_inflight_bytes{{worker=\"{i}\"}} {inflight}");
        }

        out.push_str("# HELP pylon_inflight_bytes_sum Total bytes queued across all workers\n");
        out.push_str("# TYPE pylon_inflight_bytes_sum gauge\n");
        let _ = writeln!(out, "pylon_inflight_bytes_sum {}", pc.inflight_total);

        out.push_str("# HELP pylon_worker_budget_bytes Per-worker memory budget in bytes\n");
        out.push_str("# TYPE pylon_worker_budget_bytes gauge\n");
        let _ = writeln!(out, "pylon_worker_budget_bytes {}", pc.worker_budget_bytes);

        out.push_str("# HELP pylon_budget_factor PSI memory-pressure budget factor (0.0–1.0)\n");
        out.push_str("# TYPE pylon_budget_factor gauge\n");
        let _ = writeln!(out, "pylon_budget_factor {:.3}", pc.budget_factor);

        out.push_str(
            "# HELP pylon_accepted_connections_total Cumulative connections accepted per worker\n",
        );
        out.push_str("# TYPE pylon_accepted_connections_total counter\n");
        for (i, &accepted) in pc.accepted.iter().enumerate() {
            let _ = writeln!(
                out,
                "pylon_accepted_connections_total{{worker=\"{i}\"}} {accepted}"
            );
        }

        out.push_str("# HELP pylon_codel_dropped_total Frames dropped by CoDel staleness check per worker (cumulative)\n");
        out.push_str("# TYPE pylon_codel_dropped_total counter\n");
        for (i, &codel) in pc.codel_dropped.iter().enumerate() {
            let _ = writeln!(out, "pylon_codel_dropped_total{{worker=\"{i}\"}} {codel}");
        }

        out.push_str("# HELP pylon_drophead_dropped_total Frames evicted by the per-connection drop-head queue per worker (cumulative)\n");
        out.push_str("# TYPE pylon_drophead_dropped_total counter\n");
        for (i, &drophead) in pc.drophead_dropped.iter().enumerate() {
            let _ = writeln!(
                out,
                "pylon_drophead_dropped_total{{worker=\"{i}\"}} {drophead}"
            );
        }

        out.push_str("# HELP pylon_mailbox_dropped_total Frames dropped due to per-connection mailbox full per worker (cumulative)\n");
        out.push_str("# TYPE pylon_mailbox_dropped_total counter\n");
        for (i, &mb) in pc.mailbox_dropped.iter().enumerate() {
            let _ = writeln!(out, "pylon_mailbox_dropped_total{{worker=\"{i}\"}} {mb}");
        }

        out.push_str("# HELP pylon_frame_limited_total Connections closed (4100) for exceeding the inbound frame rate limit, per worker (cumulative)\n");
        out.push_str("# TYPE pylon_frame_limited_total counter\n");
        for (i, &n) in pc.frame_limited.iter().enumerate() {
            let _ = writeln!(out, "pylon_frame_limited_total{{worker=\"{i}\"}} {n}");
        }

        out.push_str("# HELP pylon_accept_limited_total Sockets closed immediately after accept for exceeding the accept rate limit, per worker (cumulative)\n");
        out.push_str("# TYPE pylon_accept_limited_total counter\n");
        for (i, &n) in pc.accept_limited.iter().enumerate() {
            let _ = writeln!(out, "pylon_accept_limited_total{{worker=\"{i}\"}} {n}");
        }

        out.push_str("# HELP pylon_handshake_timeout_total Pre-session connections reaped for exceeding the handshake deadline, per worker (cumulative)\n");
        out.push_str("# TYPE pylon_handshake_timeout_total counter\n");
        for (i, &n) in pc.handshake_timeout.iter().enumerate() {
            let _ = writeln!(out, "pylon_handshake_timeout_total{{worker=\"{i}\"}} {n}");
        }
    }

    if let Some(ref wh) = snapshot.webhook {
        use std::sync::atomic::Ordering;
        let enqueued = wh.enqueued.load(Ordering::Relaxed);
        let dropped = wh.dropped.load(Ordering::Relaxed);
        let ok = wh.delivered_ok.load(Ordering::Relaxed);
        let failed = wh.delivered_failed.load(Ordering::Relaxed);

        out.push_str(
            "# HELP pylon_webhook_enqueued_total Total webhook events successfully enqueued\n",
        );
        out.push_str("# TYPE pylon_webhook_enqueued_total counter\n");
        let _ = writeln!(out, "pylon_webhook_enqueued_total {enqueued}");

        out.push_str("# HELP pylon_webhook_dropped_total Total webhook events dropped on full/closed mailbox\n");
        out.push_str("# TYPE pylon_webhook_dropped_total counter\n");
        let _ = writeln!(out, "pylon_webhook_dropped_total {dropped}");

        out.push_str("# HELP pylon_webhook_delivered_total Total webhook deliveries by outcome\n");
        out.push_str("# TYPE pylon_webhook_delivered_total counter\n");
        let _ = writeln!(out, "pylon_webhook_delivered_total{{status=\"ok\"}} {ok}");
        let _ = writeln!(
            out,
            "pylon_webhook_delivered_total{{status=\"failed\"}} {failed}"
        );

        if let Some(queue_depth) = snapshot.webhook_queue_depth {
            out.push_str("# HELP pylon_webhook_queue_depth Current number of events in the webhook mailbox\n");
            out.push_str("# TYPE pylon_webhook_queue_depth gauge\n");
            let _ = writeln!(out, "pylon_webhook_queue_depth {queue_depth}");
        }
    }

    if let Some(ref cm) = snapshot.cluster {
        use std::sync::atomic::Ordering;
        let dropped = cm.cmd_dropped.load(Ordering::Relaxed);
        let connected = if cm.redis_connected.load(Ordering::Relaxed) {
            1u64
        } else {
            0u64
        };

        out.push_str("# HELP pylon_cluster_cmd_dropped_total Total ClusterCmds dropped on a full bridge channel\n");
        out.push_str("# TYPE pylon_cluster_cmd_dropped_total counter\n");
        let _ = writeln!(out, "pylon_cluster_cmd_dropped_total {dropped}");

        out.push_str(
            "# HELP pylon_redis_connected Redis connection health (1=connected, 0=error)\n",
        );
        out.push_str("# TYPE pylon_redis_connected gauge\n");
        let _ = writeln!(out, "pylon_redis_connected {connected}");

        let publish_failed = cm.publish_failed.load(Ordering::Relaxed);
        out.push_str("# HELP pylon_cluster_publish_failed_total Cross-node broadcast publishes that failed (bridge channel full/closed, or a Redis publish error)\n");
        out.push_str("# TYPE pylon_cluster_publish_failed_total counter\n");
        let _ = writeln!(out, "pylon_cluster_publish_failed_total {publish_failed}");
    }

    out
}

fn bearer_token(headers: &axum::http::HeaderMap) -> &str {
    crate::http::rest::bearer_token(headers)
}

fn token_matches(presented: &str, expected: &str) -> bool {
    crate::http::rest::token_matches(expected, presented)
}

pub async fn get_metrics(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    if let Some(expected) = state.config.metrics_token.as_deref() {
        if !token_matches(bearer_token(&headers), expected) {
            return crate::http::error::RestError::not_found("Not found").into_response();
        }
    }

    use std::sync::atomic::Ordering;

    let mut apps: HashMap<String, AppMetrics> = HashMap::new();
    if let Some(known_ids) = state.apps.known_app_ids() {
        for id in known_ids {
            apps.insert(
                id,
                AppMetrics {
                    connections: 0,
                    channels_occupied: 0,
                    subscriptions: 0,
                },
            );
        }
    }
    for entry in state.conn_counts.iter() {
        let app_id = entry.key().clone();
        let connections = entry.value().load(Ordering::Relaxed) as u64;
        let summaries = state.adapter.channels(&app_id, None).await;
        let channels_occupied = summaries.iter().filter(|s| s.occupied).count() as u64;
        let subscriptions: u64 = summaries.iter().map(|s| s.subscription_count as u64).sum();
        apps.insert(
            app_id,
            AppMetrics {
                connections,
                channels_occupied,
                subscriptions,
            },
        );
    }

    let saturation = state.saturated.as_ref().map(|s| s.is_saturated());
    let percore = percore_metrics_snapshot();

    let webhook = Some(state.webhooks.metrics());
    let webhook_queue_depth = Some(state.webhooks.queue_depth());

    let cluster = state.cluster_metrics.clone();

    let body = encode(&MetricsSnapshot {
        apps,
        saturation,
        percore,
        webhook,
        webhook_queue_depth,
        cluster,
        rest_rate_limited: state.rest_limits.counts(),
        app_store_up: state.app_store_up.load(Ordering::Relaxed),
    });

    let mut response = axum::response::Response::new(axum::body::Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    response
}

#[cfg(test)]
#[path = "metrics_tests.rs"]
mod tests;
