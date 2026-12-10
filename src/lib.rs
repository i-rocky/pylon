// `deny` (not `forbid`) so the single maintainer-approved unsafe site — the fd
// transfer in `transport::rest` that moves an accepted connection from the mio
// worker to the tokio/axum REST plane (SP9) — can opt in via a local
// `#[allow(unsafe_code)]` with a `// SAFETY:` justification. `forbid` cannot be
// overridden by a local `allow`; every other module remains unsafe-free.
#![deny(unsafe_code)]

pub mod adapter;
pub mod app;
pub mod channel;
pub mod cluster;
pub mod connection;
pub mod http;
pub mod presence;
pub mod protocol;
pub mod rate;
pub mod server;
pub mod transport;
pub mod user;
pub mod webhook;
pub mod ws;

pub mod auth;

pub fn init_tracing() {
    use std::io::IsTerminal;
    use tracing_subscriber::EnvFilter;
    let mut format = crate::server::config::LogFormat::default();
    crate::server::config::env_parse("PYLON_LOG_FORMAT", &mut format);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    match format {
        crate::server::config::LogFormat::Text => {
            let _ = tracing_subscriber::fmt()
                .with_ansi(std::io::stdout().is_terminal())
                .with_env_filter(filter)
                .try_init();
        }
        crate::server::config::LogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .try_init();
        }
    }
}
