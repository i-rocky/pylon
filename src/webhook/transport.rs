use crate::auth::signature::hmac_sha256_hex;
use crate::webhook::WebhookMetrics;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};

pub fn is_private_target(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_unspecified()
                || v4.octets()[0] == 0
                || v4.is_link_local()
                || v4.is_private()
                || (v4.octets()[0] == 100 && (0x40..=0x7f).contains(&v4.octets()[1]))
                || (v4.octets()[0] == 198 && matches!(v4.octets()[1], 18 | 19))
                || v4.is_multicast()
                || v4.is_broadcast()
                || (0xf0..=0xff).contains(&v4.octets()[0])
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() || v6.is_unspecified() {
                return true;
            }
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_private_target(IpAddr::V4(v4));
            }
            if v6.segments()[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
                return true;
            }
            if let Some(v4) = v6.to_ipv4() {
                return is_private_target(IpAddr::V4(v4));
            }
            if v6.segments()[0] == 0x2002 {
                return true;
            }
            if v6.segments()[0] == 0x2001 && v6.segments()[1] == 0x0000 {
                return true;
            }
            if v6.segments()[..3] == [0x0064, 0xff9b, 0x0001] {
                return true;
            }
            (v6.segments()[0] & 0xfe00) == 0xfc00 // fc00::/7 unique-local
                || (v6.segments()[0] & 0xffc0) == 0xfe80 // fe80::/10 link-local
                || (v6.segments()[0] & 0xffc0) == 0xfec0 // fec0::/10 deprecated site-local
                || v6.is_multicast() // ff00::/8
        }
    }
}

#[async_trait]
pub trait Resolver: Send + Sync {
    async fn resolve(&self, host: &str) -> Vec<IpAddr>;
}

pub struct SystemResolver;

#[async_trait]
impl Resolver for SystemResolver {
    async fn resolve(&self, host: &str) -> Vec<IpAddr> {
        const DNS_TIMEOUT: Duration = Duration::from_secs(5);
        let Ok(Ok(addrs)) =
            tokio::time::timeout(DNS_TIMEOUT, tokio::net::lookup_host((host, 80u16))).await
        else {
            return Vec::new();
        };
        let mut ips: Vec<IpAddr> = Vec::new();
        for sa in addrs {
            if !ips.contains(&sa.ip()) {
                ips.push(sa.ip());
            }
        }
        ips
    }
}

#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct DeliveryPin {
    pub(crate) host: String,
    pub(crate) addrs: Vec<SocketAddr>,
}

#[derive(Clone)]
pub(crate) struct SsrfGuard {
    pub(crate) resolver: Arc<dyn Resolver>,
    pub(crate) allow_private: bool,
}

impl SsrfGuard {
    pub(crate) async fn check(&self, url: &str) -> Result<Option<DeliveryPin>, String> {
        let parsed = reqwest::Url::parse(url).map_err(|e| format!("invalid URL: {e}"))?;
        let scheme = parsed.scheme().to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return Err(format!(
                "unsupported scheme {scheme:?}: webhook targets must be http:// or https://"
            ));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "URL has no host".to_string())?
            .to_string();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| "unknown port for scheme".to_string())?;

        let literal = match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
            Some(v6) => v6.parse::<Ipv6Addr>().ok().map(IpAddr::V6),
            None => host.parse::<IpAddr>().ok(),
        };
        match literal {
            Some(ip) => {
                if is_private_target(ip) && !self.allow_private {
                    Err(format!(
                        "target {ip} is a private/loopback/link-local address"
                    ))
                } else {
                    Ok(None)
                }
            }
            None => {
                let ips = self.resolver.resolve(&host).await;
                if ips.is_empty() {
                    return Err(format!("host {host} did not resolve"));
                }
                let mut addrs = Vec::with_capacity(ips.len());
                for ip in ips {
                    if is_private_target(ip) && !self.allow_private {
                        return Err(format!(
                            "host {host} resolves to private/loopback/link-local address {ip}"
                        ));
                    }
                    addrs.push(SocketAddr::new(ip, port));
                }
                Ok(Some(DeliveryPin { host, addrs }))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WebhookDelivery {
    pub url: String,
    pub body: String,
    pub headers: BTreeMap<String, String>,
}

fn sort_keys(v: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match v {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = map
                .into_iter()
                .map(|(k, val)| (k, sort_keys(val)))
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(arr) => Value::Array(arr.into_iter().map(sort_keys).collect()),
        other => other,
    }
}

pub fn build_signed_delivery(
    url: &str,
    app_key: &str,
    secret: &str,
    time_ms: u64,
    events: &[Value],
    custom: &BTreeMap<String, String>,
) -> WebhookDelivery {
    let envelope = json!({ "time_ms": time_ms, "events": events });
    let body = serde_json::to_string(&sort_keys(envelope)).expect("envelope serializes");
    let signature = hmac_sha256_hex(secret, &body);

    let mut headers: BTreeMap<String, String> = custom
        .iter()
        .filter(|(k, _)| {
            !matches!(
                k.to_ascii_lowercase().as_str(),
                "content-type"
                    | "x-pusher-key"
                    | "x-pusher-signature"
                    | "host"
                    | "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "te"
                    | "upgrade"
                    | "proxy-connection"
                    | "keep-alive"
            )
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    headers.insert("Content-Type".into(), "application/json".into());
    headers.insert("X-Pusher-Key".into(), app_key.to_string());
    headers.insert("X-Pusher-Signature".into(), signature);

    WebhookDelivery {
        url: url.to_string(),
        body,
        headers,
    }
}

#[async_trait]
pub trait WebhookTransport: Send + Sync {
    async fn deliver(&self, delivery: WebhookDelivery);
}

#[derive(Clone, Default)]
pub struct RecordingTransport {
    deliveries: Arc<Mutex<Vec<WebhookDelivery>>>,
}

impl RecordingTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn recorded(&self) -> Vec<WebhookDelivery> {
        self.deliveries.lock().await.clone()
    }
}

#[async_trait]
impl WebhookTransport for RecordingTransport {
    async fn deliver(&self, delivery: WebhookDelivery) {
        self.deliveries.lock().await.push(delivery);
    }
}

#[async_trait]
pub(crate) trait AttemptSender: Send + Sync {
    async fn post(&self, delivery: &WebhookDelivery) -> Result<u16, String>;
}

struct GuardedDnsResolver {
    resolver: Arc<dyn Resolver>,
    allow_private: bool,
}

impl reqwest::dns::Resolve for GuardedDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let resolver = self.resolver.clone();
        let allow_private = self.allow_private;
        let host = name.as_str().to_string();
        Box::pin(async move {
            let ips = resolver.resolve(&host).await;
            if ips.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("webhook host {host:?} did not resolve"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            if !allow_private && ips.iter().any(|ip| is_private_target(*ip)) {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("webhook host {host:?} resolved to a private address"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            let addrs: reqwest::dns::Addrs =
                Box::new(ips.into_iter().map(|ip| std::net::SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

struct ReqwestSender {
    client: reqwest::Client,
}

impl ReqwestSender {
    fn shared_guarded(
        timeout_ms: u64,
        resolver: Arc<dyn Resolver>,
        allow_private: bool,
    ) -> Result<Self, reqwest::Error> {
        let client = reqwest_client_builder(timeout_ms)
            .dns_resolver(Arc::new(GuardedDnsResolver {
                resolver,
                allow_private,
            }))
            .build()?;
        Ok(Self { client })
    }
}

fn reqwest_client_builder(timeout_ms: u64) -> reqwest::ClientBuilder {
    crate::transport::tls::install_crypto_provider();
    reqwest::Client::builder()
        .timeout(Duration::from_millis(timeout_ms))
        .redirect(reqwest::redirect::Policy::none())
}

#[async_trait]
impl AttemptSender for ReqwestSender {
    async fn post(&self, delivery: &WebhookDelivery) -> Result<u16, String> {
        let mut req = self.client.post(&delivery.url).body(delivery.body.clone());
        for (k, v) in &delivery.headers {
            req = req.header(k, v);
        }
        match req.send().await {
            Ok(resp) => Ok(resp.status().as_u16()),
            Err(e) => Err(e.to_string()),
        }
    }
}

pub struct HttpTransport {
    sender: Arc<dyn AttemptSender>,
    backoff_base_ms: u64,
    backoff_cap_ms: u64,
    retry_budget_ms: u64,
    semaphore: Arc<Semaphore>,
    task_semaphore: Arc<Semaphore>,
    guard: Option<SsrfGuard>,
    metrics: Arc<WebhookMetrics>,
}

impl HttpTransport {
    pub fn new(
        backoff_base_ms: u64,
        backoff_cap_ms: u64,
        retry_budget_ms: u64,
        timeout_ms: u64,
        max_concurrency: usize,
        allow_private_targets: bool,
        metrics: Arc<WebhookMetrics>,
    ) -> Result<Self, reqwest::Error> {
        let resolver: Arc<dyn Resolver> = Arc::new(SystemResolver);
        let sender = Arc::new(ReqwestSender::shared_guarded(
            timeout_ms,
            resolver.clone(),
            allow_private_targets,
        )?);
        let guard = SsrfGuard {
            resolver,
            allow_private: allow_private_targets,
        };
        Ok(Self::with_sender_and_guard(
            sender,
            Some(guard),
            backoff_base_ms,
            backoff_cap_ms,
            retry_budget_ms,
            max_concurrency,
            metrics,
        ))
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn with_resolver(
        resolver: Arc<dyn Resolver>,
        allow_private_targets: bool,
        backoff_base_ms: u64,
        backoff_cap_ms: u64,
        retry_budget_ms: u64,
        timeout_ms: u64,
        max_concurrency: usize,
        metrics: Arc<WebhookMetrics>,
    ) -> Result<Self, reqwest::Error> {
        let sender = Arc::new(ReqwestSender::shared_guarded(
            timeout_ms,
            resolver.clone(),
            allow_private_targets,
        )?);
        let guard = SsrfGuard {
            resolver,
            allow_private: allow_private_targets,
        };
        Ok(Self::with_sender_and_guard(
            sender,
            Some(guard),
            backoff_base_ms,
            backoff_cap_ms,
            retry_budget_ms,
            max_concurrency,
            metrics,
        ))
    }

    #[cfg(test)]
    pub(crate) fn with_sender(
        sender: Arc<dyn AttemptSender>,
        backoff_base_ms: u64,
        backoff_cap_ms: u64,
        retry_budget_ms: u64,
        max_concurrency: usize,
        metrics: Arc<WebhookMetrics>,
    ) -> Self {
        Self::with_sender_and_guard(
            sender,
            None,
            backoff_base_ms,
            backoff_cap_ms,
            retry_budget_ms,
            max_concurrency,
            metrics,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_sender_and_guard(
        sender: Arc<dyn AttemptSender>,
        guard: Option<SsrfGuard>,
        backoff_base_ms: u64,
        backoff_cap_ms: u64,
        retry_budget_ms: u64,
        max_concurrency: usize,
        metrics: Arc<WebhookMetrics>,
    ) -> Self {
        let max_tasks = max_concurrency.saturating_mul(16).max(256);
        Self {
            sender,
            backoff_base_ms,
            backoff_cap_ms: backoff_cap_ms.max(1),
            retry_budget_ms,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            task_semaphore: Arc::new(Semaphore::new(max_tasks)),
            guard,
            metrics,
        }
    }
}

#[async_trait]
impl WebhookTransport for HttpTransport {
    async fn deliver(&self, delivery: WebhookDelivery) {
        let Ok(_task_permit) = self.task_semaphore.clone().try_acquire_owned() else {
            tracing::warn!(
                url = %delivery.url,
                "webhook task queue saturated; shedding delivery"
            );
            self.metrics
                .delivered_failed
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let sender = self.sender.clone();
        let guard = self.guard.clone();
        let base = self.backoff_base_ms;
        let cap = self.backoff_cap_ms;
        let budget = self.retry_budget_ms;
        let sem = self.semaphore.clone();
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            let _task_permit = _task_permit;
            if let Some(g) = guard.as_ref() {
                if let Err(reason) = g.check(&delivery.url).await {
                    tracing::warn!(
                        url = %delivery.url,
                        reason = %reason,
                        "webhook target refused by SSRF guard; dropping without retry"
                    );
                    metrics.delivered_failed.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }

            let mut permit = match sem.acquire().await {
                Ok(p) => p,
                Err(_) => {
                    metrics.delivered_failed.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            };

            let start = tokio::time::Instant::now();
            let mut delay_ms = base.max(1).min(cap);
            let mut attempt: u32 = 0;
            loop {
                match sender.post(&delivery).await {
                    Ok(status) if (200..300).contains(&status) => {
                        metrics.delivered_ok.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    Ok(status) => {
                        tracing::debug!(
                            url = %delivery.url,
                            status,
                            attempt,
                            "webhook non-2xx; retrying"
                        );
                    }
                    Err(e) => {
                        tracing::debug!(
                            url = %delivery.url,
                            error = %e,
                            attempt,
                            "webhook transport error; retrying"
                        );
                    }
                }
                drop(permit);
                let elapsed = start.elapsed();
                if elapsed >= Duration::from_millis(budget) {
                    tracing::warn!(
                        url = %delivery.url,
                        budget_ms = budget,
                        attempts = attempt + 1,
                        "webhook delivery exhausted retry budget; dropping"
                    );
                    metrics.delivered_failed.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let remaining_ms = budget.saturating_sub(elapsed.as_millis() as u64);
                tokio::time::sleep(Duration::from_millis(delay_ms.min(remaining_ms))).await;
                delay_ms = delay_ms.saturating_mul(2).min(cap);
                attempt += 1;
                permit = match sem.acquire().await {
                    Ok(p) => p,
                    Err(_) => {
                        metrics.delivered_failed.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                };
            }
        });
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
