use crate::adapter::Adapter;
use crate::app::App;
use crate::connection::handle::{ConnectionHandle, Mailbox, MailboxNotify};
use crate::protocol::command::ClientCommand;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

pub struct ConnectionContext {
    pub app: Arc<App>,
    pub socket_id: SocketId,
    pub self_tx: Sender<Box<ServerEvent>>,
    pub adapter: Arc<dyn Adapter>,
    pub limits: crate::server::config::Limits,
    pub subscribed: HashSet<String>,
    pub user: Option<crate::user::AuthenticatedUser>,
    pub webhooks: crate::webhook::WebhookHandle,
    pub presence_membership: std::collections::HashMap<String, String>,
    pub client_event_rate: crate::ws::rate::RateWindow,
    pub saturated: Option<crate::transport::fanout::SaturationFlag>,
    pub clustered: bool,
    pub mailbox_notify: Option<MailboxNotify>,
    pub mailbox_dropped: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    pub capabilities: crate::protocol::codec::Capabilities,
}

pub(in crate::ws) fn note_broadcast_drop(
    result: Result<(), crate::adapter::BroadcastError>,
    app: &str,
    channel: &str,
) {
    if let Err(e) = result {
        tracing::warn!(app, channel, error = %e, "cluster publish failed; broadcast dropped");
    }
}

impl ConnectionContext {
    pub(in crate::ws) fn is_saturated(&self) -> bool {
        self.saturated.as_ref().is_some_and(|s| s.is_saturated())
    }

    pub(crate) fn handle(&self) -> ConnectionHandle {
        ConnectionHandle {
            socket_id: self.socket_id,
            mailbox: Mailbox::new(
                self.self_tx.clone(),
                self.mailbox_notify.clone(),
                self.mailbox_dropped.clone(),
            ),
        }
    }

    pub(in crate::ws) fn send_self(&self, event: ServerEvent) {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
            self.self_tx.try_send(Box::new(event))
        {
            if let Some(ctr) = &self.mailbox_dropped {
                ctr.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    pub(in crate::ws) fn emit_webhook(&self, event: crate::webhook::event::WebhookEvent) {
        self.webhooks.enqueue(event);
    }

    pub(in crate::ws) async fn notify_watchers(&self, user_id: &str, name: &str) {
        let watchers = self.adapter.watchers_of(&self.app.id, user_id).await;
        if watchers.is_empty() {
            return;
        }
        let ev = ServerEvent::WatchlistEvents {
            events: vec![crate::protocol::event::WatchlistChange {
                name: name.to_string(),
                user_ids: vec![user_id.to_string()],
            }],
        };
        for h in watchers {
            let _ = h.mailbox.send(ev.clone());
        }
    }

    pub async fn dispatch(&mut self, cmd: ClientCommand) {
        match cmd {
            ClientCommand::Ping => self.send_self(ServerEvent::Pong),
            ClientCommand::Subscribe {
                channel,
                auth,
                channel_data,
            } => self.subscribe(channel, auth, channel_data).await,
            ClientCommand::Unsubscribe { channel } => self.unsubscribe(channel).await,
            ClientCommand::ClientEvent {
                event,
                channel,
                data,
            } => self.client_event(event, channel, data).await,
            ClientCommand::Signin { auth, user_data } => self.signin(auth, user_data).await,
            ClientCommand::Unknown(_) => {}
        }
    }

    async fn unsubscribe(&mut self, channel: String) {
        if self.subscribed.remove(&channel) {
            self.presence_membership.remove(&channel);
            let out = self
                .adapter
                .unsubscribe(&self.app.id, &channel, &self.socket_id)
                .await;
            if !self.clustered {
                if let Some(leave) = out.presence {
                    if leave.last_for_user {
                        let uid = leave.user_id.clone();
                        note_broadcast_drop(
                            self.adapter
                                .broadcast(
                                    &self.app.id,
                                    &channel,
                                    ServerEvent::MemberRemoved {
                                        channel: channel.clone(),
                                        user_id: leave.user_id,
                                    },
                                    None,
                                )
                                .await,
                            &self.app.id,
                            &channel,
                        );
                        if self.app.has_member_removed_webhooks {
                            self.emit_webhook(crate::webhook::event::WebhookEvent::MemberRemoved {
                                app: self.app.id.clone(),
                                channel: channel.clone(),
                                user_id: uid,
                            });
                        }
                    }
                }
            }
            if !self.clustered && out.vacated && self.app.has_channel_vacated_webhooks {
                self.emit_webhook(crate::webhook::event::WebhookEvent::ChannelVacated {
                    app: self.app.id.clone(),
                    channel: channel.clone(),
                });
            }
            self.maybe_emit_count(&channel, out.subscription_count)
                .await;
        }
    }

    pub(in crate::ws) async fn maybe_emit_count(&self, channel: &str, count: usize) {
        if self.clustered {
            return;
        }
        if crate::channel::kind::ChannelInfo::of(channel).auth
            == crate::channel::kind::AuthKind::Presence
        {
            return;
        }
        if self.app.subscription_count_enabled {
            note_broadcast_drop(
                self.adapter
                    .broadcast(
                        &self.app.id,
                        channel,
                        ServerEvent::SubscriptionCount {
                            channel: channel.to_string(),
                            count,
                        },
                        None,
                    )
                    .await,
                &self.app.id,
                channel,
            );
            if count > 0 && self.app.has_subscription_count_webhooks {
                self.emit_webhook(crate::webhook::event::WebhookEvent::SubscriptionCount {
                    app: self.app.id.clone(),
                    channel: channel.to_string(),
                    count,
                });
            }
        }
    }

    pub async fn on_close(&mut self) {
        let channels: Vec<String> = self.subscribed.iter().cloned().collect();
        for channel in channels {
            self.unsubscribe(channel).await;
        }
        if let Some(user) = self.user.take() {
            let outcome = self
                .adapter
                .signout_user(&self.app.id, &user.id, &self.socket_id)
                .await;
            if !self.clustered && outcome.last_for_user {
                self.notify_watchers(&user.id, "offline").await;
            }
        }
        self.adapter.unwatch(&self.app.id, &self.socket_id).await;
    }
}

#[cfg(test)]
#[path = "handler_tests.rs"]
mod tests;
