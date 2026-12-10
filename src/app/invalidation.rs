use super::purger::AppPurger;
use fred::interfaces::PubsubInterface;
use fred::prelude::*;
use std::sync::Arc;

pub struct AppInvalidator {
    publish_pool: Pool,
    channel: String,
    sub_task: tokio::task::JoinHandle<()>,
}

impl Drop for AppInvalidator {
    fn drop(&mut self) {
        self.sub_task.abort();
    }
}

pub const INVALIDATE_CHANNEL: &str = "pylon:app:invalidate";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InvalidateAction {
    #[default]
    Refresh,
    Remove,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct InvalidateMsg {
    id: String,
    key: String,
    #[serde(default)]
    action: InvalidateAction,
}

impl AppInvalidator {
    pub async fn spawn(url: &str, purger: Arc<AppPurger>) -> anyhow::Result<Arc<Self>> {
        Self::spawn_with_prefix(url, "pylon", purger).await
    }

    pub async fn spawn_with_prefix(
        url: &str,
        prefix: &str,
        purger: Arc<AppPurger>,
    ) -> anyhow::Result<Arc<Self>> {
        let channel = if prefix.is_empty() || prefix == "pylon" {
            INVALIDATE_CHANNEL.to_string()
        } else {
            format!("{prefix}:app:invalidate")
        };
        let policy = ReconnectPolicy::new_exponential(0, 100, 30_000, 2);
        let mut builder = Builder::from_config(Config::from_url(url)?);
        builder.set_policy(policy);

        let publish_pool = builder.build_pool(2)?;
        publish_pool.init().await?;

        let sub = builder.build_subscriber_client()?;
        sub.init().await?;
        let _mgr = sub.manage_subscriptions();
        sub.subscribe(&channel).await?;
        let mut rx = sub.message_rx();
        let sub_task = tokio::spawn(async move {
            let _sub = sub;
            let _sub_mgr = _mgr;
            loop {
                match rx.recv().await {
                    Ok(msg) => match msg.value.into_string() {
                        Some(s) => {
                            if let Ok(m) = serde_json::from_str::<InvalidateMsg>(&s) {
                                match m.action {
                                    InvalidateAction::Refresh => {
                                        purger.refresh(&m.id, &m.key).await
                                    }
                                    InvalidateAction::Remove => purger.purge(&m.id, &m.key).await,
                                }
                            } else {
                                tracing::warn!(payload = %s, "bad app-invalidate message");
                            }
                        }
                        None => {
                            tracing::warn!("dropped non-UTF8 app-invalidate payload");
                        }
                    },
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(
                            skipped = n,
                            "app-invalidate sub stream lagged; dropped messages"
                        );
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Ok(Arc::new(Self {
            publish_pool,
            channel,
            sub_task,
        }))
    }

    pub async fn publish(
        &self,
        id: &str,
        key: &str,
        action: InvalidateAction,
    ) -> anyhow::Result<()> {
        let payload = serde_json::to_string(&InvalidateMsg {
            id: id.into(),
            key: key.into(),
            action,
        })?;
        let _: () = self
            .publish_pool
            .next()
            .publish(&self.channel, payload)
            .await?;
        Ok(())
    }
}
