use super::{App, AppLookupError};
use fred::prelude::*;
use std::sync::Arc;

#[derive(Debug)]
pub enum L2Hit {
    Found(Arc<App>),
    Disabled,
}

const DISABLED_MARKER: &str = "__PYLON_APP_DISABLED__";

#[derive(Clone)]
pub struct RedisAppCache {
    pool: Pool,
    prefix: String,
    ttl_secs: i64,
}

impl RedisAppCache {
    pub async fn connect(url: &str, pool_size: usize, ttl_secs: u64) -> anyhow::Result<Self> {
        Self::connect_with_prefix(url, "pylon", pool_size, ttl_secs).await
    }

    pub async fn connect_with_prefix(
        url: &str,
        prefix: &str,
        pool_size: usize,
        ttl_secs: u64,
    ) -> anyhow::Result<Self> {
        crate::transport::tls::install_crypto_provider();
        let config = Config::from_url(url)?;
        let policy = ReconnectPolicy::new_exponential(0, 100, 30_000, 2);
        let conn_cfg = ConnectionConfig {
            connection_timeout: std::time::Duration::from_secs(10),
            ..Default::default()
        };
        let perf_cfg = PerformanceConfig {
            default_command_timeout: std::time::Duration::from_secs(10),
            ..Default::default()
        };
        let mut builder = Builder::from_config(config);
        builder.set_policy(policy);
        builder.set_connection_config(conn_cfg);
        builder.set_performance_config(perf_cfg);
        let pool = builder.build_pool(pool_size.max(1))?;
        pool.init().await?;
        let prefix = if prefix.is_empty() {
            "pylon".to_string()
        } else {
            prefix.to_string()
        };
        Ok(Self {
            pool,
            prefix,
            ttl_secs: ttl_secs as i64,
        })
    }

    fn id_key(&self, id: &str) -> String {
        format!("{}:app:id:{id}", self.prefix)
    }
    fn key_key(&self, key: &str) -> String {
        format!("{}:app:key:{key}", self.prefix)
    }

    pub async fn get_id(&self, id: &str) -> Result<Option<L2Hit>, AppLookupError> {
        self.get(&self.id_key(id)).await
    }
    pub async fn get_key(&self, key: &str) -> Result<Option<L2Hit>, AppLookupError> {
        self.get(&self.key_key(key)).await
    }

    async fn get(&self, k: &str) -> Result<Option<L2Hit>, AppLookupError> {
        let raw: Option<String> = self
            .pool
            .get(k)
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        match raw {
            None => Ok(None),
            Some(s) if s == DISABLED_MARKER => Ok(Some(L2Hit::Disabled)),
            Some(s) => {
                let mut app: App =
                    serde_json::from_str(&s).map_err(|e| AppLookupError::Decode(e.to_string()))?;
                app.recompute_has_flags();
                Ok(Some(L2Hit::Found(Arc::new(app))))
            }
        }
    }

    pub async fn del(&self, id: &str, key: &str) -> Result<(), AppLookupError> {
        let _: () = self
            .pool
            .del(self.id_key(id))
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        if !key.is_empty() {
            let _: () = self
                .pool
                .del(self.key_key(key))
                .await
                .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        }
        Ok(())
    }

    pub async fn put(&self, app: &App) -> Result<(), AppLookupError> {
        if self.ttl_secs <= 0 {
            return Ok(());
        }
        let s = serde_json::to_string(app).map_err(|e| AppLookupError::Decode(e.to_string()))?;
        let exp = Some(Expiration::EX(self.ttl_secs));
        let _: () = self
            .pool
            .set(self.id_key(&app.id), s.clone(), exp.clone(), None, false)
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        let _: () = self
            .pool
            .set(self.key_key(&app.key), s, exp, None, false)
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        Ok(())
    }

    pub async fn put_disabled_id(&self, id: &str) -> Result<(), AppLookupError> {
        self.put_disabled_at(&self.id_key(id)).await
    }

    pub async fn put_disabled_key(&self, key: &str) -> Result<(), AppLookupError> {
        self.put_disabled_at(&self.key_key(key)).await
    }

    async fn put_disabled_at(&self, k: &str) -> Result<(), AppLookupError> {
        if self.ttl_secs <= 0 {
            return Ok(());
        }
        let exp = Some(Expiration::EX(self.ttl_secs));
        let _: () = self
            .pool
            .set(k, DISABLED_MARKER, exp, None, false)
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?;
        Ok(())
    }
}
