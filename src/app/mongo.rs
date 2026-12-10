use super::{App, AppLookup, AppLookupError, AppManager};
use mongodb::{bson::doc, Client, Collection};
use std::sync::Arc;

#[derive(Clone)]
pub struct MongoAppManager {
    db: mongodb::Database,
    apps: Collection<App>,
}

impl MongoAppManager {
    pub async fn connect(uri: &str) -> anyhow::Result<Self> {
        let mut opts = mongodb::options::ClientOptions::parse(uri).await?;
        let timeout = std::time::Duration::from_secs(10);
        if opts.connect_timeout.is_none() {
            opts.connect_timeout = Some(timeout);
        }
        if opts.server_selection_timeout.is_none() {
            opts.server_selection_timeout = Some(timeout);
        }
        let client = Client::with_options(opts)?;
        let db = client.default_database().ok_or_else(|| {
            anyhow::anyhow!("mongo URI must include a database name (mongodb://host/dbname)")
        })?;
        Ok(Self {
            db: db.clone(),
            apps: db.collection::<App>("apps"),
        })
    }

    async fn find(&self, field: &str, val: &str) -> Result<AppLookup, AppLookupError> {
        let filter = doc! { field: val };
        match self
            .apps
            .find_one(filter)
            .await
            .map_err(|e| AppLookupError::Backend(e.to_string()))?
        {
            None => Ok(AppLookup::NotFound),
            Some(mut app) => {
                app.recompute_has_flags();
                app.validate().map_err(AppLookupError::Decode)?;
                if app.enabled {
                    Ok(AppLookup::Found(Arc::new(app)))
                } else {
                    Ok(AppLookup::Disabled)
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl AppManager for MongoAppManager {
    async fn by_id(&self, id: &str) -> Result<AppLookup, AppLookupError> {
        self.find("id", id).await
    }
    async fn by_key(&self, key: &str) -> Result<AppLookup, AppLookupError> {
        self.find("key", key).await
    }

    async fn probe(&self) -> Result<(), AppLookupError> {
        self.db
            .run_command(doc! { "ping": 1 })
            .await
            .map(|_| ())
            .map_err(|e| AppLookupError::Backend(e.to_string()))
    }
}
