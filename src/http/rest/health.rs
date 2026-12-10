use crate::server::router::AppState;
use axum::extract::State;
use axum::http::StatusCode;
use std::sync::atomic::Ordering;

pub async fn get_health() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok")
}

pub fn readiness(workers_up: bool, draining: bool) -> bool {
    workers_up && !draining
}

pub async fn get_ready(State(state): State<AppState>) -> (StatusCode, &'static str) {
    let workers_up = crate::transport::percore_metrics_snapshot().is_some();
    let draining = state.draining.load(Ordering::Relaxed);
    if readiness(workers_up, draining) {
        (StatusCode::OK, "ready")
    } else if draining {
        (StatusCode::SERVICE_UNAVAILABLE, "draining")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "starting")
    }
}

#[cfg(test)]
mod tests {
    use super::readiness;

    #[test]
    fn not_up_not_draining_not_ready() {
        assert!(!readiness(false, false));
    }

    #[test]
    fn not_up_draining_not_ready() {
        assert!(!readiness(false, true));
    }

    #[test]
    fn up_draining_not_ready() {
        assert!(!readiness(true, true));
    }

    #[test]
    fn up_not_draining_ready() {
        assert!(readiness(true, false));
    }
}
