pub mod client;
pub mod envelope;
pub mod keys;
pub mod presence;
pub mod pubsub;
pub mod sweeper;
pub mod user;

use super::{Adapter, BroadcastError};
use crate::adapter::local::LocalAdapter;
use crate::channel::cache::CachedEvent;
use crate::channel::outcome::{ChannelSummary, SubscribeOutcome, UnsubscribeOutcome};
use crate::channel::registry::Registry;
use crate::connection::handle::ConnectionHandle;
use crate::presence::member::PresenceMember;
use crate::protocol::event::{PresencePayload, ServerEvent};
use crate::protocol::socket_id::SocketId;
use crate::server::config::ServerConfig;
use crate::user::{UserJoinOutcome, UserLeaveOutcome};
use async_trait::async_trait;
use dashmap::DashMap;
use fred::clients::Pool;
use fred::interfaces::{EventInterface, HashesInterface, KeysInterface, SetsInterface};
use fred::types::Expiration;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

type LocalGroups = [((String, String), Vec<SocketId>)];

/// Membership reconciliation loop. Every `presence_heartbeat_secs` this node
/// re-asserts, from its own registry, the whole of what Redis must know about it:
/// each local member's and binding's `expireAt` stamp, those hashes' whole-key TTL
/// backstops, the `apps` / `chans` / `users` sets they are enumerated through, and
/// the pub/sub subscriptions that carry cross-node traffic to this node.
///
/// Every write here is a LEVEL re-assertion of node-local truth, never an edge.
/// That is what bounds the blast radius of a lost edge: an index entry or a Redis
/// `SUBSCRIBE` missed because a bridge command was dropped, a Redis restart wiped
/// the keyspace, or a sweeper false-reap removed live members is restored on the
/// next tick instead of staying lost for the life of the process. A dead node
/// simply stops ticking — its stamps go stale and the sweeper reaps them.
///
/// The pub/sub half costs no Redis round-trip when nothing is missing: the desired
/// set is diffed against the subscriber client's own tracked-channel set in memory.
///
/// F11 batching: ONE pipeline per tick carries every Redis write. Members are
/// grouped per channel hash into a single multi-field `HSET` (all of this node's
/// member tokens → the tick's shared `expireAt`) followed by that hash's whole-key
/// `EXPIRE` re-arm, then one `SADD` per app for each index. Every command is
/// idempotent, so a Redis error fails the tick's whole batch and the loop simply
/// retries it next tick — the stamp horizon (`membership_ttl_secs`, default 60s)
/// spans multiple ticks. Logged and skipped, never fatal.
async fn membership_reconcile_loop(
    local: Arc<LocalAdapter>,
    pool: Pool,
    sub: fred::clients::SubscriberClient,
    keys: keys::Keys,
    node_id: String,
    cfg: RedisConfig,
) {
    let interval = Duration::from_secs(cfg.presence_heartbeat_secs.max(1));
    let mut ticker = tokio::time::interval(interval);
    loop {
        ticker.tick().await;
        let members = local.local_members();
        let bindings = local.local_user_bindings();
        if members.is_empty() && bindings.is_empty() {
            continue;
        }
        resubscribe_missing(&sub, &keys, &members, &bindings, cfg.sharded_pubsub).await;
        if let Err(e) = restamp_and_reindex(&pool, &keys, &node_id, &members, &bindings, &cfg).await
        {
            tracing::warn!(
                error = %e,
                channels = members.len(),
                users = bindings.len(),
                "redis membership reconcile failed; retrying the whole batch next tick"
            );
        }
    }
}

async fn resubscribe_missing(
    sub: &fred::clients::SubscriberClient,
    keys: &keys::Keys,
    members: &LocalGroups,
    bindings: &LocalGroups,
    sharded: bool,
) {
    let tracked: std::collections::BTreeSet<String> = sub
        .tracked_channels()
        .into_iter()
        .chain(sub.tracked_shard_channels())
        .map(|c| c.to_string())
        .collect();
    let wanted = members
        .iter()
        .map(|((app, channel), _)| keys.msg(app, channel))
        .chain(
            bindings
                .iter()
                .map(|((app, user_id), _)| keys.usermsg(app, user_id)),
        );
    for key in wanted.filter(|k| !tracked.contains(k)) {
        match pubsub::sub_channel(sub, key.clone(), sharded).await {
            Ok(()) => tracing::info!(
                channel = %key,
                "reconciled a missing Redis subscription this node has local members for"
            ),
            Err(e) => tracing::warn!(
                error = %e, channel = %key,
                "failed to reconcile a missing Redis subscription; retrying next tick"
            ),
        }
    }
}

async fn restamp_and_reindex(
    pool: &Pool,
    keys: &keys::Keys,
    node_id: &str,
    members: &LocalGroups,
    bindings: &LocalGroups,
    cfg: &RedisConfig,
) -> Result<(), fred::error::Error> {
    let expire_at = (now_ms() + cfg.membership_ttl_secs * 1000).to_string();
    let stamps = |socket_ids: &Vec<SocketId>| -> Vec<(String, String)> {
        socket_ids
            .iter()
            .map(|sid| (keys::member_token(node_id, sid.as_str()), expire_at.clone()))
            .collect()
    };

    let pipe = pool.next().pipeline();
    for ((app, channel), socket_ids) in members {
        let occ = keys.occ(app, channel);
        pipe.hset::<(), _, _>(&occ, stamps(socket_ids)).await?;
        pipe.expire::<(), _>(&occ, cfg.occ_ttl_secs() as i64, None)
            .await?;
    }
    for ((app, user_id), socket_ids) in bindings {
        let usr = keys.usr(app, user_id);
        pipe.hset::<(), _, _>(&usr, stamps(socket_ids)).await?;
        pipe.expire::<(), _>(&usr, cfg.membership_ttl_secs as i64, None)
            .await?;
    }

    let channels_by_app = group_by_app(members);
    let users_by_app = group_by_app(bindings);
    for (app, channels) in &channels_by_app {
        pipe.sadd::<(), _, _>(keys.chans(app), channels.clone())
            .await?;
    }
    for (app, users) in &users_by_app {
        pipe.sadd::<(), _, _>(keys.users(app), users.clone())
            .await?;
    }
    let apps: Vec<String> = channels_by_app
        .keys()
        .chain(users_by_app.keys())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    pipe.sadd::<(), _, _>(keys.apps(), apps).await?;
    pipe.all::<()>().await
}

fn group_by_app(groups: &LocalGroups) -> std::collections::BTreeMap<String, Vec<String>> {
    let mut by_app: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for ((app, name), _) in groups {
        by_app.entry(app.clone()).or_default().push(name.clone());
    }
    by_app
}

async fn node_heartbeat_loop(
    pool: Pool,
    keys: keys::Keys,
    node_id: String,
    interval_secs: u64,
    ttl_secs: u64,
    connected: Option<Arc<AtomicBool>>,
    conn_counts: Option<Arc<DashMap<String, Arc<AtomicUsize>>>>,
) {
    let interval = interval_secs.max(1);
    let ttl = (3 * interval) as i64;
    let scripts = client::Scripts::new();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval));
    loop {
        ticker.tick().await;
        let node_key = keys.node(&node_id);
        let set_ok = pool
            .next()
            .set::<(), _, _>(
                &node_key,
                "1",
                Some(fred::types::Expiration::EX(ttl)),
                None,
                false,
            )
            .await;
        if let Err(ref e) = set_ok {
            if let Some(ref c) = connected {
                c.store(false, Ordering::Relaxed);
            }
            tracing::warn!(error = %e, node_id, "redis node heartbeat SET failed; skipping this tick");
            continue;
        }
        let sadd_ok = pool
            .next()
            .sadd::<i64, _, _>(keys.nodes(), node_id.clone())
            .await;
        if let Err(ref e) = sadd_ok {
            if let Some(ref c) = connected {
                c.store(false, Ordering::Relaxed);
            }
            tracing::warn!(error = %e, node_id, "redis node heartbeat SADD nodes failed; skipping this tick");
            continue;
        }
        let nodeconns = keys.nodeconns(&node_id);
        let armed: Result<i64, _> = pool.next().expire(&nodeconns, ttl_secs as i64, None).await;
        match armed {
            Ok(1) => {}
            Ok(_) => {
                reseed_node_capacity(
                    &pool,
                    &scripts,
                    &keys,
                    &node_id,
                    ttl_secs,
                    conn_counts.as_deref(),
                )
                .await
            }
            Err(e) => {
                tracing::warn!(error = %e, node_id, "redis nodeconns TTL refresh failed; retrying next tick");
            }
        }
        if let Some(ref c) = connected {
            c.store(true, Ordering::Relaxed);
        }
    }
}

async fn reseed_node_capacity(
    pool: &Pool,
    scripts: &client::Scripts,
    keys: &keys::Keys,
    node_id: &str,
    ttl_secs: u64,
    conn_counts: Option<&DashMap<String, Arc<AtomicUsize>>>,
) {
    let Some(counts) = conn_counts else {
        return;
    };
    let mut argv = vec![
        keys.nodeconns_prefix(),
        node_id.to_string(),
        ttl_secs.to_string(),
    ];
    for entry in counts.iter() {
        let live = entry.value().load(Ordering::SeqCst);
        if live > 0 {
            argv.push(entry.key().clone());
            argv.push(live.to_string());
        }
    }
    let apps = (argv.len() - 3) / 2;
    if apps == 0 {
        return;
    }
    match scripts
        .reseed_node_capacity
        .evalsha_with_reload::<i64, _, _>(
            pool.next(),
            vec![keys.appconns(), keys.nodeconns(node_id), keys.nodes()],
            argv,
        )
        .await
    {
        Ok(_) => tracing::info!(
            node_id,
            apps,
            "re-seeded this node's per-app capacity counts and rebuilt their cluster totals from every node's counts"
        ),
        Err(e) => {
            tracing::warn!(error = %e, node_id, "redis nodeconns re-seed failed; retrying next tick")
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct RedisConfig {
    pub membership_ttl_secs: u64,
    pub presence_heartbeat_secs: u64,
    pub node_heartbeat_secs: u64,
    pub sweep_interval_secs: u64,
    pub webhook_vacated_grace_ms: u64,
    pub sharded_pubsub: bool,
    pub envelope_compat: bool,
}

impl RedisConfig {
    fn from_server_config(cfg: &ServerConfig) -> Self {
        Self {
            membership_ttl_secs: cfg.redis_membership_ttl_secs,
            presence_heartbeat_secs: cfg.redis_presence_heartbeat_secs,
            node_heartbeat_secs: cfg.redis_node_heartbeat_secs,
            sweep_interval_secs: cfg.redis_sweep_interval_secs,
            webhook_vacated_grace_ms: cfg.webhook_vacated_grace_ms,
            sharded_pubsub: cfg.redis_sharded_pubsub,
            envelope_compat: cfg.cluster_envelope_compat,
        }
    }

    pub(crate) fn node_conns_ttl_secs(&self) -> u64 {
        4 * self.node_heartbeat_secs.max(1) + 4 * self.sweep_interval_secs.max(1) + 5
    }

    pub(crate) fn occ_ttl_secs(&self) -> u64 {
        self.membership_ttl_secs + 4 * self.sweep_interval_secs.max(1) + 5
    }
}

pub struct RedisAdapter {
    local: Arc<LocalAdapter>,
    clients: client::RedisClients,
    keys: keys::Keys,
    node_id: String,
    cfg: RedisConfig,
    scripts: client::Scripts,
    #[allow(dead_code)]
    recv_handle: JoinHandle<()>,
    #[allow(dead_code)]
    reconcile_handle: JoinHandle<()>,
    #[allow(dead_code)]
    node_heartbeat_handle: JoinHandle<()>,
    sweeper_handle: std::sync::Mutex<Option<JoinHandle<()>>>,
}

impl RedisAdapter {
    pub async fn new(cfg: &ServerConfig) -> anyhow::Result<Self> {
        Self::with_local(
            cfg,
            Arc::new(LocalAdapter::new(
                Arc::new(Registry::new()),
                Arc::new(crate::adapter::app_registry::AppRegistry::new()),
            )),
            None,
            None,
        )
        .await
    }

    pub async fn with_local(
        cfg: &ServerConfig,
        local: Arc<LocalAdapter>,
        redis_connected: Option<Arc<AtomicBool>>,
        conn_counts: Option<Arc<DashMap<String, Arc<AtomicUsize>>>>,
    ) -> anyhow::Result<Self> {
        let node_id = uuid::Uuid::new_v4().to_string();
        let keys = keys::Keys::new(&cfg.redis_prefix);
        let clients = client::RedisClients::connect(&cfg.redis_url, cfg.redis_pool_size).await?;

        let rx = clients.sub.message_rx();
        let recv_local = local.clone();
        let recv_node = node_id.clone();
        let recv_handle =
            tokio::spawn(async move { pubsub::receive_loop(rx, recv_local, recv_node).await });

        let redis_cfg = RedisConfig::from_server_config(cfg);
        if redis_cfg.sharded_pubsub {
            tracing::info!(
                "PYLON_REDIS_SHARDED_PUBSUB enabled: using SSUBSCRIBE/SPUBLISH (requires Redis 7.0+ on every node)"
            );
        }

        let rc_local = local.clone();
        let rc_pool = clients.pool.clone();
        let rc_sub = clients.sub.clone();
        let rc_keys = keys.clone();
        let rc_node = node_id.clone();
        let reconcile_handle = tokio::spawn(async move {
            membership_reconcile_loop(rc_local, rc_pool, rc_sub, rc_keys, rc_node, redis_cfg).await
        });

        let nh_pool = clients.pool.clone();
        let nh_keys = keys.clone();
        let nh_node = node_id.clone();
        let nh_interval = redis_cfg.node_heartbeat_secs;
        let nh_conns_ttl = redis_cfg.node_conns_ttl_secs();
        let node_heartbeat_handle = tokio::spawn(async move {
            node_heartbeat_loop(
                nh_pool,
                nh_keys,
                nh_node,
                nh_interval,
                nh_conns_ttl,
                redis_connected,
                conn_counts,
            )
            .await
        });

        Ok(Self {
            local,
            clients,
            keys,
            node_id,
            cfg: redis_cfg,
            scripts: client::Scripts::new(),
            recv_handle,
            reconcile_handle,
            node_heartbeat_handle,
            sweeper_handle: std::sync::Mutex::new(None),
        })
    }

    pub fn start_sweeper(&self, webhooks: crate::webhook::WebhookHandle) {
        let interval_secs = self.cfg.sweep_interval_secs.max(1);
        let lease_ms = (interval_secs * 1000 * 3).max(5000);
        let pool = self.clients.pool.clone();
        let keys = self.keys.clone();
        let node_id = self.node_id.clone();
        let sharded = self.cfg.sharded_pubsub;
        let envelope_compat = self.cfg.envelope_compat;
        let handle = tokio::spawn(async move {
            sweeper::sweeper_loop(
                pool,
                keys,
                node_id,
                lease_ms,
                interval_secs,
                sharded,
                envelope_compat,
                webhooks,
            )
            .await
        });
        if let Ok(mut guard) = self.sweeper_handle.lock() {
            *guard = Some(handle);
        }
    }

    #[doc(hidden)]
    pub async fn sweep_now(
        &self,
        webhooks: &crate::webhook::WebhookHandle,
        now_ms: u64,
    ) -> (bool, usize, Vec<(String, String)>) {
        let lease_ms = (self.cfg.sweep_interval_secs.max(1) * 1000 * 3).max(5000);
        let report = sweeper::sweep_once(
            &self.clients.pool,
            &self.scripts,
            &self.keys,
            &self.node_id,
            lease_ms,
            self.cfg.sharded_pubsub,
            self.cfg.envelope_compat,
            webhooks,
            now_ms,
        )
        .await;
        (report.acquired, report.reaped, report.vacated)
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    #[doc(hidden)]
    pub fn tracked_redis_channels(&self) -> Vec<String> {
        self.clients
            .sub
            .tracked_channels()
            .into_iter()
            .chain(self.clients.sub.tracked_shard_channels())
            .map(|c| c.to_string())
            .collect()
    }
}

impl RedisAdapter {
    #[doc(hidden)]
    pub async fn cluster_sub_channel(&self, app: &str, channel: &str) {
        let msg_key = self.keys.msg(app, channel);
        if let Err(e) =
            pubsub::sub_channel(&self.clients.sub, msg_key.clone(), self.cfg.sharded_pubsub).await
        {
            tracing::warn!(
                error = %e,
                channel = %msg_key,
                "failed to SUBSCRIBE to Redis msg channel on 0→1 edge"
            );
        }
    }

    #[doc(hidden)]
    pub async fn cluster_unsub_channel(&self, app: &str, channel: &str) {
        let msg_key = self.keys.msg(app, channel);
        if let Err(e) =
            pubsub::unsub_channel(&self.clients.sub, msg_key.clone(), self.cfg.sharded_pubsub).await
        {
            tracing::warn!(
                error = %e,
                channel = %msg_key,
                "failed to UNSUBSCRIBE from Redis msg channel on 1→0 edge"
            );
        }
    }

    async fn has_local_subscribers(&self, app: &str, channel: &str) -> bool {
        self.local.channel(app, channel).await.subscription_count > 0
    }

    #[doc(hidden)]
    pub async fn cluster_subscribe(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
        node_first: bool,
    ) -> (usize, bool) {
        if node_first {
            self.cluster_sub_channel(app, channel).await;
        }
        self.cluster_membership_join(app, channel, socket_id).await
    }

    #[doc(hidden)]
    pub async fn cluster_membership_join(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> (usize, bool) {
        let ttl_secs = self.cfg.membership_ttl_secs;
        let occ = self.keys.occ(app, channel);
        let chans = self.keys.chans(app);
        let token = keys::member_token(&self.node_id, socket_id.as_str());
        let argv = vec![
            token,
            (now_ms() + ttl_secs * 1000).to_string(),
            self.cfg.occ_ttl_secs().to_string(),
            channel.to_string(),
        ];
        let mut count = 0usize;
        let mut occupied = false;
        match self
            .scripts
            .membership_join
            .evalsha_with_reload::<i64, _, _>(self.clients.pool.next(), vec![occ, chans], argv)
            .await
        {
            Ok(c) => {
                count = c as usize;
                occupied = c == 1;
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    app, channel,
                    "redis SUBSCRIBE membership script failed; keeping node-local count"
                );
            }
        }

        if let Err(e) = self
            .clients
            .pool
            .next()
            .sadd::<i64, _, _>(self.keys.apps(), app.to_string())
            .await
        {
            tracing::warn!(error = %e, app, "redis SADD apps failed; sweeper may miss this app");
        }

        (count, occupied)
    }

    #[doc(hidden)]
    pub async fn cluster_unsubscribe(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
        node_last: bool,
    ) -> (usize, bool) {
        self.cluster_unsubscribe_checked(app, channel, socket_id, node_last)
            .await
            .unwrap_or((0, false))
    }

    async fn cluster_unsubscribe_checked(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
        node_last: bool,
    ) -> Option<(usize, bool)> {
        if node_last && !self.has_local_subscribers(app, channel).await {
            self.cluster_unsub_channel(app, channel).await;
        }

        let occ = self.keys.occ(app, channel);
        let chans = self.keys.chans(app);
        let token = keys::member_token(&self.node_id, socket_id.as_str());
        let argv = vec![token, channel.to_string()];
        match self
            .scripts
            .unsubscribe
            .evalsha_with_reload::<(i64, i64), _, _>(
                self.clients.pool.next(),
                vec![occ, chans],
                argv,
            )
            .await
        {
            Ok((count, won)) => Some((count as usize, won == 1)),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    app, channel,
                    "redis UNSUBSCRIBE membership script failed; keeping node-local count"
                );
                None
            }
        }
    }

    #[doc(hidden)]
    pub async fn cluster_presence_join(
        &self,
        app: &str,
        channel: &str,
        member: &PresenceMember,
        socket_id: &SocketId,
        max_members: Option<usize>,
    ) -> anyhow::Result<Option<(bool, PresencePayload)>> {
        presence::join(
            &self.scripts,
            &self.clients.pool,
            &self.keys,
            &self.node_id,
            app,
            channel,
            member,
            socket_id,
            max_members,
        )
        .await
    }

    #[doc(hidden)]
    pub async fn cluster_presence_leave(
        &self,
        app: &str,
        channel: &str,
        user_id: &str,
        socket_id: &SocketId,
    ) -> anyhow::Result<bool> {
        presence::leave(
            &self.scripts,
            &self.clients.pool,
            &self.keys,
            &self.node_id,
            app,
            channel,
            user_id,
            socket_id,
        )
        .await
    }

    #[doc(hidden)]
    pub async fn cluster_signin(
        &self,
        app: &str,
        user_id: &str,
        socket_id: &SocketId,
        node_first: bool,
    ) -> bool {
        if node_first {
            if let Err(e) = pubsub::sub_channel(
                &self.clients.sub,
                self.keys.usermsg(app, user_id),
                self.cfg.sharded_pubsub,
            )
            .await
            {
                tracing::warn!(error = %e, app, user_id, "failed to SUBSCRIBE usermsg on local 0→1");
            }
        }

        if let Err(e) = self
            .clients
            .pool
            .next()
            .sadd::<i64, _, _>(self.keys.apps(), app.to_string())
            .await
        {
            tracing::warn!(error = %e, app, "redis SADD apps (signin) failed; sweeper may miss this app");
        }

        match user::signin(
            &self.scripts,
            &self.clients.pool,
            &self.keys,
            &self.node_id,
            app,
            user_id,
            socket_id,
            self.cfg.membership_ttl_secs,
        )
        .await
        {
            Ok(first) => {
                if first {
                    // Notify the cluster the user came online. Remote nodes deliver
                    // it to their local watchers; the origin's local watchers are
                    // notified directly (self-dedup'd by the receive loop).
                    user::publish(
                        &self.clients.pool,
                        &self.keys.watch(app, user_id),
                        &self.node_id,
                        app,
                        user_id,
                        envelope::EnvelopeKind::WatchOnline,
                        serde_json::Value::Null,
                        self.cfg.sharded_pubsub,
                        self.cfg.envelope_compat,
                    )
                    .await;
                }
                first
            }
            Err(e) => {
                tracing::warn!(error = %e, app, user_id, "redis user signin failed; keeping node-local");
                node_first
            }
        }
    }

    #[doc(hidden)]
    pub async fn cluster_signout(
        &self,
        app: &str,
        user_id: &str,
        socket_id: &SocketId,
        node_last: bool,
    ) -> bool {
        if node_last && !self.local.is_user_online(app, user_id).await {
            if let Err(e) = pubsub::unsub_channel(
                &self.clients.sub,
                self.keys.usermsg(app, user_id),
                self.cfg.sharded_pubsub,
            )
            .await
            {
                tracing::warn!(error = %e, app, user_id, "failed to UNSUBSCRIBE usermsg on local 1→0");
            }
        }

        match user::signout(
            &self.scripts,
            &self.clients.pool,
            &self.keys,
            &self.node_id,
            app,
            user_id,
            socket_id,
        )
        .await
        {
            Ok(last) => {
                if last {
                    user::publish(
                        &self.clients.pool,
                        &self.keys.watch(app, user_id),
                        &self.node_id,
                        app,
                        user_id,
                        envelope::EnvelopeKind::WatchOffline,
                        serde_json::Value::Null,
                        self.cfg.sharded_pubsub,
                        self.cfg.envelope_compat,
                    )
                    .await;
                }
                last
            }
            Err(e) => {
                tracing::warn!(error = %e, app, user_id, "redis user signout failed; keeping node-local");
                node_last
            }
        }
    }

    #[doc(hidden)]
    pub async fn cluster_watch(
        &self,
        app: &str,
        watched: &[String],
        newly_watched: &[String],
    ) -> Vec<String> {
        for u in newly_watched {
            if let Err(e) = pubsub::sub_channel(
                &self.clients.sub,
                self.keys.watch(app, u),
                self.cfg.sharded_pubsub,
            )
            .await
            {
                tracing::warn!(error = %e, app, user = %u, "failed to SUBSCRIBE watch channel");
            }
        }
        let mut online = Vec::new();
        for u in watched {
            match user::is_online(&self.clients.pool, &self.keys, app, u).await {
                Ok(true) => online.push(u.clone()),
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(error = %e, app, user = %u, "redis is_online failed; using local for snapshot");
                    if self.local.is_user_online(app, u).await {
                        online.push(u.clone());
                    }
                }
            }
        }
        online
    }

    #[doc(hidden)]
    pub async fn cluster_unwatch(&self, app: &str, no_longer_watched: &[String]) {
        for u in no_longer_watched {
            if !self.local.watchers_of(app, u).await.is_empty() {
                continue;
            }
            if let Err(e) = pubsub::unsub_channel(
                &self.clients.sub,
                self.keys.watch(app, u),
                self.cfg.sharded_pubsub,
            )
            .await
            {
                tracing::warn!(error = %e, app, user = %u, "failed to UNSUBSCRIBE watch channel");
            }
        }
    }

    #[doc(hidden)]
    pub async fn cluster_admit_app(&self, app: &str, capacity: u32) -> Option<bool> {
        let ttl = self.cfg.node_conns_ttl_secs();
        match self
            .scripts
            .admit_app
            .evalsha_with_reload::<i64, _, _>(
                self.clients.pool.next(),
                vec![self.keys.appconns(), self.keys.nodeconns(&self.node_id)],
                vec![app.to_string(), capacity.to_string(), ttl.to_string()],
            )
            .await
        {
            Ok(1) => Some(true),
            Ok(_) => Some(false),
            Err(e) => {
                tracing::warn!(error = %e, app, "redis app admission script failed; failing open");
                None
            }
        }
    }

    #[doc(hidden)]
    pub async fn cluster_release_app(&self, app: &str) {
        if let Err(e) = self
            .scripts
            .release_app
            .evalsha_with_reload::<i64, _, _>(
                self.clients.pool.next(),
                vec![self.keys.appconns(), self.keys.nodeconns(&self.node_id)],
                vec![app.to_string()],
            )
            .await
        {
            tracing::warn!(error = %e, app, "redis app release script failed; the unit stays on this node's hash until the sweeper reclaims it at node death (heartbeat re-seed covers a hash-expiring outage)");
        }
    }

    #[doc(hidden)]
    pub async fn cluster_publish_broadcast(
        &self,
        app: &str,
        channel: &str,
        frame: String,
        except: Option<&SocketId>,
    ) -> Result<(), BroadcastError> {
        let env = envelope::Envelope {
            node_id: self.node_id.clone(),
            app: app.to_string(),
            kind: envelope::EnvelopeKind::Broadcast,
            channel: channel.to_string(),
            event: serde_json::Value::String(frame.clone()),
            except: except.map(|s| s.as_str().to_string()),
            frame_b64: Some(envelope::Envelope::encode_frame_b64(&frame)),
        };
        let payload = match String::from_utf8(env.encode_with(self.cfg.envelope_compat)) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, app, channel, "envelope was not valid UTF-8");
                return Err(BroadcastError::Publish(e.to_string()));
            }
        };
        let key = self.keys.msg(app, channel);
        if let Err(e) =
            client::publish_channel(&self.clients.pool, &key, payload, self.cfg.sharded_pubsub)
                .await
        {
            tracing::warn!(error = %e, app, channel, "redis publish failed");
            return Err(BroadcastError::Publish(e.to_string()));
        }
        Ok(())
    }
}

impl Drop for RedisAdapter {
    fn drop(&mut self) {
        self.recv_handle.abort();
        self.reconcile_handle.abort();
        self.node_heartbeat_handle.abort();
        self.clients.sub_manager.abort();
        if let Ok(guard) = self.sweeper_handle.lock() {
            if let Some(h) = guard.as_ref() {
                h.abort();
            }
        }
    }
}

#[async_trait]
impl Adapter for RedisAdapter {
    async fn subscribe(
        &self,
        app: &str,
        channel: &str,
        handle: ConnectionHandle,
        member: Option<PresenceMember>,
    ) -> SubscribeOutcome {
        let socket_id = handle.socket_id;

        let mut out = self.local.subscribe(app, channel, handle, member).await;

        let node_first = out.subscription_count == 1;

        let (count, occupied) = self
            .cluster_subscribe(app, channel, &socket_id, node_first)
            .await;
        if count > 0 {
            out.subscription_count = count;
            out.occupied = occupied;
        }

        if let Some(join) = out.presence.as_mut() {
            let admitted = match self
                .cluster_presence_join(app, channel, &join.member, &socket_id, None)
                .await
            {
                Ok(admitted) => admitted,
                Err(e) => {
                    tracing::warn!(error = %e, app, channel, "redis presence join failed; keeping node-local roster");
                    None
                }
            };
            if let Some((first_for_user, roster)) = admitted {
                join.first_for_user = first_for_user;
                join.roster_frame = Arc::from(
                    crate::protocol::wire::encode(
                        crate::protocol::wire::ACTIVE_VERSIONS[0],
                        &ServerEvent::SubscriptionSucceeded {
                            channel: channel.to_string(),
                            presence: Some(roster),
                        },
                    )
                    .as_str(),
                );
            }
        }

        out
    }

    async fn unsubscribe(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> UnsubscribeOutcome {
        let mut out = self.local.unsubscribe(app, channel, socket_id).await;

        let node_last = out.subscription_count == 0;

        // Presence BEFORE the membership half, so the `chans` index entry — the only
        // handle the sweeper has on this channel's presence side-tables, and the one
        // structure with no TTL — outlives them: a crash between the two calls then
        // leaves reachable state the sweeper's vacate can still drain, never a roster
        // nothing enumerates. Overwrites last_for_user with the cluster refcount edge.
        if let Some(leave) = out.presence.as_mut() {
            match self
                .cluster_presence_leave(app, channel, &leave.user_id, socket_id)
                .await
            {
                Ok(last_for_user) => leave.last_for_user = last_for_user,
                Err(e) => {
                    tracing::warn!(error = %e, app, channel, "redis presence leave failed; keeping node-local last_for_user");
                }
            }
        }

        if let Some((count, vacated)) = self
            .cluster_unsubscribe_checked(app, channel, socket_id, node_last)
            .await
        {
            out.subscription_count = count;
            out.vacated = vacated;
        }

        out
    }

    async fn broadcast(
        &self,
        app: &str,
        channel: &str,
        event: ServerEvent,
        except: Option<SocketId>,
    ) -> Result<(), BroadcastError> {
        let frame = crate::protocol::wire::encode_raw(&event);

        self.cluster_publish_broadcast(app, channel, frame.to_string(), except.as_ref())
            .await?;

        self.local
            .broadcast(app, channel, ServerEvent::Raw(frame.clone()), except)
            .await
    }

    async fn channels(&self, app: &str, prefix: Option<&str>) -> Vec<ChannelSummary> {
        let client = self.clients.pool.next();
        let members: Result<Vec<String>, _> = client.smembers(self.keys.chans(app)).await;
        let members = match members {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, app, "redis SMEMBERS chans failed; falling back to local channels");
                return self.local.channels(app, prefix).await;
            }
        };

        let mut out = Vec::new();
        for name in members {
            if let Some(p) = prefix {
                if !name.starts_with(p) {
                    continue;
                }
            }
            let count: Result<i64, _> = client.hlen(self.keys.occ(app, &name)).await;
            let count = match count {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(error = %e, app, channel = %name, "redis HLEN occ failed; falling back to local channels");
                    return self.local.channels(app, prefix).await;
                }
            };
            if count <= 0 {
                continue;
            }
            let user_count = if presence::is_presence(&name) {
                presence::user_count(&self.clients.pool, &self.keys, app, &name)
                    .await
                    .ok()
            } else {
                None
            };
            out.push(ChannelSummary {
                name,
                occupied: true,
                subscription_count: count as usize,
                user_count,
            });
        }
        out
    }

    async fn channel(&self, app: &str, channel: &str) -> ChannelSummary {
        let count: Result<i64, _> = self
            .clients
            .pool
            .next()
            .hlen(self.keys.occ(app, channel))
            .await;
        match count {
            Ok(count) => {
                let user_count = if presence::is_presence(channel) {
                    match presence::user_count(&self.clients.pool, &self.keys, app, channel).await {
                        Ok(n) => Some(n),
                        Err(e) => {
                            tracing::warn!(error = %e, app, channel, "redis presence user_count failed; using local");
                            self.local.channel(app, channel).await.user_count
                        }
                    }
                } else {
                    None
                };
                ChannelSummary {
                    name: channel.to_string(),
                    occupied: count > 0,
                    subscription_count: count as usize,
                    user_count,
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, app, channel, "redis HLEN occ failed; falling back to local channel");
                self.local.channel(app, channel).await
            }
        }
    }

    async fn presence_members(&self, app: &str, channel: &str) -> Vec<PresenceMember> {
        match presence::members(&self.clients.pool, &self.keys, app, channel).await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, app, channel, "redis presence_members failed; falling back to local");
                self.local.presence_members(app, channel).await
            }
        }
    }

    async fn resend_presence_ack(
        &self,
        app: &str,
        channel: &str,
        mailbox: crate::connection::handle::Mailbox,
    ) {
        if !presence::is_presence(channel) {
            return;
        }
        match presence::roster(&self.clients.pool, &self.keys, app, channel).await {
            Ok(roster) => {
                let _ = mailbox.send(ServerEvent::SubscriptionSucceeded {
                    channel: channel.to_string(),
                    presence: Some(roster),
                });
            }
            Err(e) => {
                tracing::warn!(error = %e, app, channel, "redis presence roster read failed; subscription_succeeded not re-sent");
            }
        }
    }

    async fn cache_set(&self, app: &str, channel: &str, event: CachedEvent, ttl: Duration) {
        let key = self.keys.cache(app, channel);
        let json = match serde_json::to_string(&event) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, app, channel, "redis cache_set serialize failed");
                return;
            }
        };
        let ttl_ms = ttl.as_millis() as u64;
        if ttl_ms == 0 {
            let _ = self.clients.pool.next().del::<(), _>(key).await;
            return;
        }
        if let Err(e) = self
            .clients
            .pool
            .next()
            .set::<(), _, _>(key, json, Some(Expiration::PX(ttl_ms as i64)), None, false)
            .await
        {
            tracing::warn!(error = %e, app, channel, "redis cache_set failed");
        }
    }

    async fn cache_get(&self, app: &str, channel: &str) -> Option<CachedEvent> {
        let key = self.keys.cache(app, channel);
        let raw: Option<String> = match self.clients.pool.next().get(key).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, app, channel, "redis cache_get failed");
                return None;
            }
        };
        raw.and_then(|s| serde_json::from_str::<CachedEvent>(&s).ok())
    }

    async fn signin_user(
        &self,
        app: &str,
        user_id: &str,
        handle: ConnectionHandle,
    ) -> UserJoinOutcome {
        let socket_id = handle.socket_id;
        let mut out = self.local.signin_user(app, user_id, handle).await;

        let node_first = out.first_for_user;

        out.first_for_user = self
            .cluster_signin(app, user_id, &socket_id, node_first)
            .await;
        out
    }

    async fn signout_user(
        &self,
        app: &str,
        user_id: &str,
        socket_id: &SocketId,
    ) -> UserLeaveOutcome {
        let mut out = self.local.signout_user(app, user_id, socket_id).await;

        let node_last = out.last_for_user;

        out.last_for_user = self
            .cluster_signout(app, user_id, socket_id, node_last)
            .await;
        out
    }

    async fn is_user_online(&self, app: &str, user_id: &str) -> bool {
        match user::is_online(&self.clients.pool, &self.keys, app, user_id).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, app, user_id, "redis is_user_online failed; falling back to local");
                self.local.is_user_online(app, user_id).await
            }
        }
    }

    async fn send_to_user(&self, app: &str, user_id: &str, event: ServerEvent) {
        let frame = crate::protocol::wire::encode_raw(&event);

        self.local
            .send_to_user(app, user_id, ServerEvent::Raw(frame.clone()))
            .await;

        user::publish(
            &self.clients.pool,
            &self.keys.usermsg(app, user_id),
            &self.node_id,
            app,
            user_id,
            envelope::EnvelopeKind::UserSend,
            serde_json::Value::String(frame.to_string()),
            self.cfg.sharded_pubsub,
            self.cfg.envelope_compat,
        )
        .await;
    }

    async fn terminate_user(&self, app: &str, user_id: &str) -> Vec<SocketId> {
        let ids = self.local.terminate_user(app, user_id).await;
        user::publish(
            &self.clients.pool,
            &self.keys.usermsg(app, user_id),
            &self.node_id,
            app,
            user_id,
            envelope::EnvelopeKind::UserTerminate,
            serde_json::Value::Null,
            self.cfg.sharded_pubsub,
            self.cfg.envelope_compat,
        )
        .await;
        ids
    }

    async fn purge_app(&self, app_id: &str) -> Vec<SocketId> {
        let ids = self.local.purge_app(app_id).await;
        // Best-effort: remove this app from the cluster `apps` set so the sweeper
        // will no longer enumerate it. Failure is logged and ignored — the entry is
        // bounded and the sweeper degrades gracefully if it lingers.
        if let Err(e) = self
            .clients
            .pool
            .next()
            .srem::<i64, _, _>(self.keys.apps(), app_id.to_string())
            .await
        {
            tracing::warn!(error = %e, app = app_id, "redis SREM apps during purge failed (ignored)");
        }
        ids
    }

    async fn watch(
        &self,
        app: &str,
        handle: ConnectionHandle,
        watched: Vec<String>,
    ) -> Vec<String> {
        let (_local_online, newly_watched) = self.local.watch_edges(app, handle, watched.clone());
        self.cluster_watch(app, &watched, &newly_watched).await
    }

    async fn unwatch(&self, app: &str, socket_id: &SocketId) {
        let no_longer_watched = self.local.unwatch_edges(app, socket_id);
        self.cluster_unwatch(app, &no_longer_watched).await;
    }

    async fn watchers_of(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle> {
        self.local.watchers_of(app, user_id).await
    }
}
