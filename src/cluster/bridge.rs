use crate::adapter::local::LocalAdapter;
use crate::adapter::redis::RedisAdapter;
use crate::adapter::Adapter;
use crate::app::AppManager;
use crate::channel::kind::{AuthKind, ChannelInfo};
use crate::connection::handle::Mailbox;
use crate::presence::member::PresenceMember;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use crate::server::config::ServerConfig;
use crate::webhook::event::WebhookEvent;
use crate::webhook::WebhookHandle;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use tokio::sync::mpsc;

pub struct ClusterMetrics {
    pub cmd_dropped: AtomicU64,
    pub publish_failed: AtomicU64,
    pub redis_connected: Arc<AtomicBool>,
}

impl ClusterMetrics {
    pub fn new() -> Self {
        Self {
            cmd_dropped: AtomicU64::new(0),
            publish_failed: AtomicU64::new(0),
            redis_connected: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl Default for ClusterMetrics {
    fn default() -> Self {
        Self::new()
    }
}

const CMD_CHANNEL_CAPACITY: usize = 8192;

const ADMIT_REPLY_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(1000);

pub enum ClusterCmd {
    Publish {
        app: Arc<str>,
        channel: Arc<str>,
        frame: String,
        except: Option<SocketId>,
    },
    Subscribe {
        app: Arc<str>,
        channel: Arc<str>,
        socket_id: SocketId,
        mailbox: Mailbox,
        node_first: bool,
    },
    Unsubscribe {
        app: Arc<str>,
        channel: Arc<str>,
        socket_id: SocketId,
        node_last: bool,
    },
    PresenceSubscribe {
        app: Arc<str>,
        channel: Arc<str>,
        member: PresenceMember,
        socket_id: SocketId,
        mailbox: Mailbox,
        node_first: bool,
    },
    PresenceLeave {
        app: Arc<str>,
        channel: Arc<str>,
        user_id: String,
        socket_id: SocketId,
        node_last: bool,
    },
    /// User signin: record the cluster-wide USER_SIGNIN refcount + the node-local
    /// `usermsg` subscribe-on-first, and — on the cluster-wide first connection for this
    /// user — publish `WatchOnline` (REMOTE watchers) AND notify THIS node's LOCAL
    /// watchers directly (the publish self-dedups on the origin, so its own local
    /// watchers must be notified here). `node_first` is the worker's node-local 0→1
    /// edge (from `LocalAdapter::signin_user`). Maps to [`RedisAdapter::cluster_signin`].
    Signin {
        app: Arc<str>,
        user_id: String,
        socket_id: SocketId,
        node_first: bool,
    },
    Signout {
        app: Arc<str>,
        user_id: String,
        socket_id: SocketId,
        node_last: bool,
    },
    Watch {
        app: Arc<str>,
        socket_id: SocketId,
        watched: Vec<String>,
        newly_watched: Vec<String>,
        mailbox: Mailbox,
    },
    Unwatch {
        app: Arc<str>,
        socket_id: SocketId,
        no_longer_watched: Vec<String>,
    },
    AdmitApp {
        app: Arc<str>,
        capacity: u32,
        reply: std::sync::mpsc::SyncSender<Option<bool>>,
    },
    ReleaseApp {
        app: Arc<str>,
    },
    PresenceAck {
        app: Arc<str>,
        channel: Arc<str>,
        mailbox: Mailbox,
    },
}

#[derive(Clone)]
pub struct ClusterHandle {
    tx: mpsc::Sender<ClusterCmd>,
    node_id: Arc<str>,
    metrics: Arc<ClusterMetrics>,
}

impl ClusterHandle {
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn test_handle(tx: mpsc::Sender<ClusterCmd>) -> ClusterHandle {
        ClusterHandle {
            tx,
            node_id: Arc::from("test-node"),
            metrics: Arc::new(ClusterMetrics::new()),
        }
    }

    pub fn metrics(&self) -> Arc<ClusterMetrics> {
        self.metrics.clone()
    }

    pub fn publish(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        frame: String,
        except: Option<SocketId>,
    ) -> Result<(), crate::adapter::BroadcastError> {
        let cmd = ClusterCmd::Publish {
            app,
            channel,
            frame,
            except,
        };
        match self.tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.cmd_dropped.fetch_add(1, Ordering::Relaxed);
                self.metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                tracing::debug!("cluster bridge channel full; dropping cross-node publish");
                Err(crate::adapter::BroadcastError::Publish(
                    "cluster bridge channel full or closed".into(),
                ))
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.cmd_dropped.fetch_add(1, Ordering::Relaxed);
                self.metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                tracing::debug!("cluster bridge gone; dropping cross-node publish");
                Err(crate::adapter::BroadcastError::Publish(
                    "cluster bridge channel full or closed".into(),
                ))
            }
        }
    }

    pub fn subscribe(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        socket_id: SocketId,
        mailbox: Mailbox,
        node_first: bool,
    ) {
        let cmd = ClusterCmd::Subscribe {
            app,
            channel,
            socket_id,
            mailbox,
            node_first,
        };
        self.send_cmd(cmd, "subscribe");
    }

    pub fn unsubscribe(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        socket_id: SocketId,
        node_last: bool,
    ) {
        self.send_cmd(
            ClusterCmd::Unsubscribe {
                app,
                channel,
                socket_id,
                node_last,
            },
            "unsubscribe",
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn presence_subscribe(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        member: PresenceMember,
        socket_id: SocketId,
        mailbox: Mailbox,
        node_first: bool,
    ) {
        self.send_cmd(
            ClusterCmd::PresenceSubscribe {
                app,
                channel,
                member,
                socket_id,
                mailbox,
                node_first,
            },
            "presence subscribe",
        );
    }

    pub fn presence_leave(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        user_id: String,
        socket_id: SocketId,
        node_last: bool,
    ) {
        self.send_cmd(
            ClusterCmd::PresenceLeave {
                app,
                channel,
                user_id,
                socket_id,
                node_last,
            },
            "presence leave",
        );
    }

    pub fn signin(&self, app: Arc<str>, user_id: String, socket_id: SocketId, node_first: bool) {
        self.send_cmd(
            ClusterCmd::Signin {
                app,
                user_id,
                socket_id,
                node_first,
            },
            "signin",
        );
    }

    pub fn signout(&self, app: Arc<str>, user_id: String, socket_id: SocketId, node_last: bool) {
        self.send_cmd(
            ClusterCmd::Signout {
                app,
                user_id,
                socket_id,
                node_last,
            },
            "signout",
        );
    }

    pub fn watch(
        &self,
        app: Arc<str>,
        socket_id: SocketId,
        watched: Vec<String>,
        newly_watched: Vec<String>,
        mailbox: Mailbox,
    ) {
        self.send_cmd(
            ClusterCmd::Watch {
                app,
                socket_id,
                watched,
                newly_watched,
                mailbox,
            },
            "watch",
        );
    }

    pub fn unwatch(&self, app: Arc<str>, socket_id: SocketId, no_longer_watched: Vec<String>) {
        self.send_cmd(
            ClusterCmd::Unwatch {
                app,
                socket_id,
                no_longer_watched,
            },
            "unwatch",
        );
    }

    pub fn presence_ack(&self, app: Arc<str>, channel: Arc<str>, mailbox: Mailbox) {
        self.send_cmd(
            ClusterCmd::PresenceAck {
                app,
                channel,
                mailbox,
            },
            "presence subscription re-ack",
        );
    }

    fn send_cmd(&self, cmd: ClusterCmd, op: &'static str) {
        match self.tx.try_send(cmd) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.cmd_dropped.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(op, "cluster bridge channel full; dropping command");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.cmd_dropped.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(op, "cluster bridge gone; dropping command");
            }
        }
    }

    pub fn admit_app(&self, app: &str, capacity: u32) -> Option<bool> {
        let (reply, rx) = std::sync::mpsc::sync_channel::<Option<bool>>(1);
        let cmd = ClusterCmd::AdmitApp {
            app: Arc::from(app),
            capacity,
            reply,
        };
        if let Err(e) = self.tx.try_send(cmd) {
            self.metrics.cmd_dropped.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(error = %e, "cluster bridge unavailable; app admission failing open");
            return None;
        }
        match rx.recv_timeout(ADMIT_REPLY_TIMEOUT) {
            Ok(verdict) => verdict,
            Err(_) => {
                tracing::debug!("cluster bridge verdict timed out; app admission failing open");
                None
            }
        }
    }

    pub fn release_app(&self, app: &str) {
        self.send_cmd(
            ClusterCmd::ReleaseApp {
                app: Arc::from(app),
            },
            "app capacity release",
        );
    }
}

pub struct ClusterBridge {
    handle: ClusterHandle,
    metrics: Arc<ClusterMetrics>,
    /// The node's single `RedisAdapter`, sent out of the runtime thread on the startup
    /// handshake and held here so the REST plane can drive cluster-wide reads/writes
    /// through it. There is EXACTLY ONE `RedisAdapter` per node: its one pub/sub recv loop
    /// and one `node_id` are what make cross-node self-dedup correct, so the bridge and the
    /// REST plane MUST share this same instance — never a second adapter.
    adapter: Arc<RedisAdapter>,
    webhooks: Arc<OnceLock<WebhookHandle>>,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ClusterBridge {
    pub fn handle(&self) -> ClusterHandle {
        self.handle.clone()
    }

    pub fn metrics(&self) -> Arc<ClusterMetrics> {
        self.metrics.clone()
    }

    /// The node's single `RedisAdapter`, as an `Arc<dyn Adapter>` for the REST plane to
    /// drive cluster-wide channel reads + REST broadcast publishes through. Cloning the
    /// `Arc` shares the ONE adapter (and its single recv loop / node_id) — essential for
    /// correct self-dedup; this never creates a second adapter.
    pub fn adapter(&self) -> Arc<dyn Adapter> {
        self.adapter.clone()
    }

    pub fn attach_webhooks(&self, webhooks: WebhookHandle) {
        self.adapter.start_sweeper(webhooks.clone());
        let _ = self.webhooks.set(webhooks);
    }
}

impl Drop for ClusterBridge {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            if let Err(e) = thread.join() {
                tracing::error!(?e, "cluster bridge runtime thread panicked on shutdown");
            }
        }
    }
}

pub fn start(
    cfg: &ServerConfig,
    local: Arc<LocalAdapter>,
    apps: Arc<dyn AppManager>,
    conn_counts: Arc<dashmap::DashMap<String, Arc<std::sync::atomic::AtomicUsize>>>,
) -> anyhow::Result<ClusterBridge> {
    let (tx, mut rx) = mpsc::channel::<ClusterCmd>(CMD_CHANNEL_CAPACITY);
    let shutdown = Arc::new(AtomicBool::new(false));
    let metrics = Arc::new(ClusterMetrics::new());
    let thread_redis_connected = metrics.redis_connected.clone();

    let webhooks: Arc<OnceLock<WebhookHandle>> = Arc::new(OnceLock::new());

    let cfg = cfg.clone();
    let thread_shutdown = shutdown.clone();
    let thread_webhooks = webhooks.clone();
    let thread_metrics = metrics.clone();
    let max_presence_members = cfg.limits().max_presence_members;

    let (ready_tx, ready_rx) =
        std::sync::mpsc::sync_channel::<anyhow::Result<Arc<RedisAdapter>>>(1);

    let thread = std::thread::Builder::new()
        .name("pylon-cluster-bridge".into())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(anyhow::Error::from(e)));
                    return;
                }
            };

            runtime.block_on(async move {
                let local_for_loop = local.clone();
                let adapter = match RedisAdapter::with_local(
                    &cfg,
                    local,
                    Some(thread_redis_connected),
                    Some(conn_counts),
                )
                .await
                {
                    Ok(a) => Arc::new(a),
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                        return;
                    }
                };

                if ready_tx.send(Ok(adapter.clone())).is_err() {
                    return;
                }
                drop(ready_tx);

                loop {
                    if thread_shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    let next =
                        tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv())
                            .await;
                    match next {
                        Ok(None) => break,
                        Err(_) => continue,
                        Ok(Some(cmd)) => {
                            handle_cmd(
                                &adapter,
                                &local_for_loop,
                                &apps,
                                &thread_webhooks,
                                &thread_metrics,
                                max_presence_members,
                                cmd,
                            )
                            .await;
                        }
                    }
                }
            });
        })?;

    let adapter = match ready_rx.recv() {
        Ok(Ok(adapter)) => adapter,
        Ok(Err(e)) => {
            let _ = thread.join();
            return Err(e);
        }
        Err(_) => {
            let _ = thread.join();
            return Err(anyhow::anyhow!(
                "cluster bridge runtime thread exited before reporting ready"
            ));
        }
    };

    let node_id: Arc<str> = Arc::from(adapter.node_id());
    let handle = ClusterHandle {
        tx,
        node_id,
        metrics: metrics.clone(),
    };
    Ok(ClusterBridge {
        handle,
        metrics,
        adapter,
        webhooks,
        shutdown,
        thread: Some(thread),
    })
}

/// Drain-loop dispatch for one [`ClusterCmd`]. Runs on the bridge's runtime, on the
/// node's single `RedisAdapter` (so cross-node self-dedup stays correct). Each arm does
/// ONLY the Redis/cluster half plus the cluster-wide edge emissions the connection
/// handler suppresses in cluster mode (the clustered `subscription_count` broadcast and
/// the single cluster-wide `channel_occupied` / `channel_vacated`).
async fn handle_cmd(
    adapter: &RedisAdapter,
    local: &Arc<LocalAdapter>,
    apps: &Arc<dyn AppManager>,
    webhooks: &OnceLock<WebhookHandle>,
    metrics: &ClusterMetrics,
    max_presence_members: usize,
    cmd: ClusterCmd,
) {
    match cmd {
        ClusterCmd::Publish {
            app,
            channel,
            frame,
            except,
        } => {
            if let Err(e) = adapter
                .cluster_publish_broadcast(&app, &channel, frame, except.as_ref())
                .await
            {
                metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(app = %app, channel = %channel, error = %e, "cluster publish failed");
            }
        }
        ClusterCmd::Subscribe {
            app,
            channel,
            socket_id,
            mailbox,
            node_first,
        } => {
            let (count, occupied) = adapter
                .cluster_subscribe(&app, &channel, &socket_id, node_first)
                .await;
            let a = match apps.by_id(&app).await {
                Ok(crate::app::AppLookup::Found(a)) => a,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "cluster-edge app lookup failed; skipping");
                    return;
                }
            };
            if count > 0
                && a.subscription_count_enabled
                && ChannelInfo::of(&channel).auth != AuthKind::Presence
            {
                if let Err(e) = adapter
                    .broadcast(
                        &app,
                        &channel,
                        ServerEvent::SubscriptionCount {
                            channel: channel.to_string(),
                            count,
                        },
                        None,
                    )
                    .await
                {
                    metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(app = %app, channel = %channel, error = %e, "cluster publish failed");
                }
                if a.has_subscription_count_webhooks {
                    if let Some(wh) = webhooks.get() {
                        wh.enqueue(WebhookEvent::SubscriptionCount {
                            app: app.to_string(),
                            channel: channel.to_string(),
                            count,
                        });
                    }
                }
            }
            if occupied && a.has_channel_occupied_webhooks {
                if let Some(wh) = webhooks.get() {
                    wh.enqueue(WebhookEvent::ChannelOccupied {
                        app: app.to_string(),
                        channel: channel.to_string(),
                    });
                }
            }
            if ChannelInfo::of(&channel).cache {
                match adapter.cache_get(&app, &channel).await {
                    Some(cached) => {
                        let _ = mailbox.send(ServerEvent::ChannelEvent {
                            channel: channel.to_string(),
                            event: cached.event,
                            data: serde_json::Value::String(cached.data),
                            user_id: None,
                        });
                    }
                    None => {
                        if a.has_cache_miss_webhooks {
                            if let Some(wh) = webhooks.get() {
                                wh.enqueue(WebhookEvent::CacheMiss {
                                    app: app.to_string(),
                                    channel: channel.to_string(),
                                });
                            }
                        }
                        let _ = mailbox.send(ServerEvent::CacheMiss {
                            channel: channel.to_string(),
                        });
                    }
                }
            }
        }
        ClusterCmd::Unsubscribe {
            app,
            channel,
            socket_id,
            node_last,
        } => {
            let (count, vacated) = adapter
                .cluster_unsubscribe(&app, &channel, &socket_id, node_last)
                .await;
            let a = match apps.by_id(&app).await {
                Ok(crate::app::AppLookup::Found(a)) => a,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "cluster-edge app lookup failed; skipping");
                    return;
                }
            };
            if count > 0
                && a.subscription_count_enabled
                && ChannelInfo::of(&channel).auth != AuthKind::Presence
            {
                if let Err(e) = adapter
                    .broadcast(
                        &app,
                        &channel,
                        ServerEvent::SubscriptionCount {
                            channel: channel.to_string(),
                            count,
                        },
                        None,
                    )
                    .await
                {
                    metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(app = %app, channel = %channel, error = %e, "cluster publish failed");
                }
                if a.has_subscription_count_webhooks {
                    if let Some(wh) = webhooks.get() {
                        wh.enqueue(WebhookEvent::SubscriptionCount {
                            app: app.to_string(),
                            channel: channel.to_string(),
                            count,
                        });
                    }
                }
            }
            if vacated && a.has_channel_vacated_webhooks {
                if let Some(wh) = webhooks.get() {
                    wh.enqueue(WebhookEvent::ChannelVacated {
                        app: app.to_string(),
                        channel: channel.to_string(),
                    });
                }
            }
        }
        ClusterCmd::PresenceSubscribe {
            app,
            channel,
            member,
            socket_id,
            mailbox,
            node_first,
        } => {
            if node_first {
                adapter.cluster_sub_channel(&app, &channel).await;
            }
            let admitted = match adapter
                .cluster_presence_join(
                    &app,
                    &channel,
                    &member,
                    &socket_id,
                    Some(max_presence_members),
                )
                .await
            {
                Ok(admitted) => admitted,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        app = %app, channel = %channel,
                        "redis presence join failed on bridge; sending best-effort roster"
                    );
                    let roster = adapter.presence_members(&app, &channel).await;
                    Some((false, roster_payload(roster)))
                }
            };
            let Some((first_for_user, roster)) = admitted else {
                let _ = mailbox.send(ServerEvent::SubscriptionError {
                    channel: channel.to_string(),
                    error_type: "LimitReached".to_string(),
                    error: "Presence channel is full".to_string(),
                    status: 4004,
                });
                let out = local.unsubscribe(&app, &channel, &socket_id).await;
                if out.subscription_count == 0 {
                    adapter.cluster_unsub_channel(&app, &channel).await;
                }
                return;
            };
            let (_count, occupied) = adapter
                .cluster_membership_join(&app, &channel, &socket_id)
                .await;
            let _ = mailbox.send(ServerEvent::SubscriptionSucceeded {
                channel: channel.to_string(),
                presence: Some(roster),
            });
            let a = match apps.by_id(&app).await {
                Ok(crate::app::AppLookup::Found(a)) => a,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "cluster-edge app lookup failed; skipping");
                    return;
                }
            };
            if first_for_user {
                if let Err(e) = adapter
                    .broadcast(
                        &app,
                        &channel,
                        ServerEvent::MemberAdded {
                            channel: channel.to_string(),
                            user_id: member.user_id.clone(),
                            user_info: member.user_info.clone(),
                        },
                        Some(socket_id),
                    )
                    .await
                {
                    metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(app = %app, channel = %channel, error = %e, "cluster publish failed");
                }
                if a.has_member_added_webhooks {
                    if let Some(wh) = webhooks.get() {
                        wh.enqueue(WebhookEvent::MemberAdded {
                            app: app.to_string(),
                            channel: channel.to_string(),
                            user_id: member.user_id.clone(),
                        });
                    }
                }
            }
            if occupied && a.has_channel_occupied_webhooks {
                if let Some(wh) = webhooks.get() {
                    wh.enqueue(WebhookEvent::ChannelOccupied {
                        app: app.to_string(),
                        channel: channel.to_string(),
                    });
                }
            }
        }
        ClusterCmd::PresenceLeave {
            app,
            channel,
            user_id,
            socket_id,
            node_last,
        } => {
            // Presence half FIRST: the cluster-wide `last_for_user` refcount edge. It
            // must precede the membership half below, whose 1→0 edge de-indexes the
            // channel from `chans` — the only handle the sweeper has on this channel's
            // presence side-tables, and the one structure with no TTL. Removing the
            // roster entry first keeps that index bracketing the state it describes, so
            // a crash between the two calls leaves something the sweeper's vacate can
            // still drain rather than a roster nothing enumerates. On a Redis error
            // degrade to `false` (log) so a blip never emits a spurious cross-node
            // `member_removed`.
            let last_for_user = match adapter
                .cluster_presence_leave(&app, &channel, &user_id, &socket_id)
                .await
            {
                Ok(last) => last,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        app = %app, channel = %channel,
                        "redis presence leave failed on bridge; treating as NOT last_for_user"
                    );
                    false
                }
            };
            let (_count, vacated) = adapter
                .cluster_unsubscribe(&app, &channel, &socket_id, node_last)
                .await;
            let a = match apps.by_id(&app).await {
                Ok(crate::app::AppLookup::Found(a)) => a,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "cluster-edge app lookup failed; skipping");
                    return;
                }
            };
            if last_for_user {
                if let Err(e) = adapter
                    .broadcast(
                        &app,
                        &channel,
                        ServerEvent::MemberRemoved {
                            channel: channel.to_string(),
                            user_id: user_id.clone(),
                        },
                        None,
                    )
                    .await
                {
                    metrics.publish_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(app = %app, channel = %channel, error = %e, "cluster publish failed");
                }
                if a.has_member_removed_webhooks {
                    if let Some(wh) = webhooks.get() {
                        wh.enqueue(WebhookEvent::MemberRemoved {
                            app: app.to_string(),
                            channel: channel.to_string(),
                            user_id: user_id.clone(),
                        });
                    }
                }
            }
            if vacated && a.has_channel_vacated_webhooks {
                if let Some(wh) = webhooks.get() {
                    wh.enqueue(WebhookEvent::ChannelVacated {
                        app: app.to_string(),
                        channel: channel.to_string(),
                    });
                }
            }
        }
        ClusterCmd::Signin {
            app,
            user_id,
            socket_id,
            node_first,
        } => {
            let first = adapter
                .cluster_signin(&app, &user_id, &socket_id, node_first)
                .await;
            // On the cluster-wide first connection for this user, notify THIS node's
            // LOCAL watchers directly — the WatchOnline publish self-dedups on the origin
            // node, so the recv loop will NOT re-deliver it here.
            if first {
                notify_local_watchers(local, &app, &user_id, "online").await;
            }
        }
        ClusterCmd::Signout {
            app,
            user_id,
            socket_id,
            node_last,
        } => {
            let last = adapter
                .cluster_signout(&app, &user_id, &socket_id, node_last)
                .await;
            if last {
                notify_local_watchers(local, &app, &user_id, "offline").await;
            }
        }
        ClusterCmd::Watch {
            app,
            socket_id: _,
            watched,
            newly_watched,
            mailbox,
        } => {
            let online = adapter.cluster_watch(&app, &watched, &newly_watched).await;
            if !online.is_empty() {
                let _ = mailbox.send(ServerEvent::WatchlistEvents {
                    events: vec![crate::protocol::event::WatchlistChange {
                        name: "online".to_string(),
                        user_ids: online,
                    }],
                });
            }
        }
        ClusterCmd::Unwatch {
            app,
            socket_id: _,
            no_longer_watched,
        } => {
            adapter.cluster_unwatch(&app, &no_longer_watched).await;
        }
        ClusterCmd::AdmitApp {
            app,
            capacity,
            reply,
        } => {
            let verdict = adapter.cluster_admit_app(&app, capacity).await;
            if reply.send(verdict).is_err() && verdict == Some(true) {
                adapter.cluster_release_app(&app).await;
            }
        }
        ClusterCmd::ReleaseApp { app } => {
            adapter.cluster_release_app(&app).await;
        }
        ClusterCmd::PresenceAck {
            app,
            channel,
            mailbox,
        } => {
            adapter.resend_presence_ack(&app, &channel, mailbox).await;
        }
    }
}

/// Push a single-change `watchlist_events` frame to every LOCAL connection on this node
/// that is watching `user_id`. Mirrors the pub/sub receive loop's `WatchOnline` /
/// `WatchOffline` arm EXACTLY: this is the origin node's side of a cluster online/offline
/// transition (the cross-node `WatchOnline` publish self-dedups on the origin, so its own
/// local watchers must be notified here). `name` is `"online"` or `"offline"`.
async fn notify_local_watchers(local: &LocalAdapter, app: &str, user_id: &str, name: &str) {
    let ev = ServerEvent::WatchlistEvents {
        events: vec![crate::protocol::event::WatchlistChange {
            name: name.to_string(),
            user_ids: vec![user_id.to_string()],
        }],
    };
    for h in local.watchers_of(app, user_id).await {
        let _ = h.mailbox.send(ev.clone());
    }
}

fn roster_payload(members: Vec<PresenceMember>) -> crate::protocol::event::PresencePayload {
    let mut ids: Vec<String> = members.iter().map(|m| m.user_id.clone()).collect();
    ids.sort();
    ids.dedup();
    let mut hash = serde_json::Map::new();
    for m in &members {
        hash.insert(m.user_id.clone(), m.user_info.clone());
    }
    let count = ids.len();
    crate::protocol::event::PresencePayload { ids, hash, count }
}

#[cfg(test)]
#[path = "bridge_tests.rs"]
mod tests;
