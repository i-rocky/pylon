use crate::connection::handle::ConnectionHandle;
use crate::protocol::socket_id::SocketId;
use crate::user::{UserJoinOutcome, UserLeaveOutcome};
use dashmap::DashMap;
use std::collections::HashMap;

#[derive(Default)]
pub struct UserRegistry {
    users: DashMap<(String, String), HashMap<SocketId, ConnectionHandle>>,
    watchers: DashMap<(String, String), HashMap<SocketId, ConnectionHandle>>,
    watching: DashMap<(String, SocketId), Vec<String>>,
}

impl UserRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn signin(&self, app: &str, user_id: &str, handle: ConnectionHandle) -> UserJoinOutcome {
        let mut entry = self
            .users
            .entry((app.to_string(), user_id.to_string()))
            .or_default();
        let first_for_user = entry.is_empty();
        entry.insert(handle.socket_id, handle);
        UserJoinOutcome { first_for_user }
    }

    pub fn signout(&self, app: &str, user_id: &str, socket_id: &SocketId) -> UserLeaveOutcome {
        let key = (app.to_string(), user_id.to_string());
        let last_for_user = {
            let Some(mut entry) = self.users.get_mut(&key) else {
                return UserLeaveOutcome {
                    last_for_user: false,
                };
            };
            entry.remove(socket_id);
            entry.is_empty()
        };
        self.users.remove_if(&key, |_, sockets| sockets.is_empty());
        UserLeaveOutcome { last_for_user }
    }

    pub fn handles(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle> {
        self.users
            .get(&(app.to_string(), user_id.to_string()))
            .map(|e| e.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn is_online(&self, app: &str, user_id: &str) -> bool {
        self.users
            .get(&(app.to_string(), user_id.to_string()))
            .is_some_and(|e| !e.is_empty())
    }

    pub fn watch(
        &self,
        app: &str,
        handle: ConnectionHandle,
        watched: Vec<String>,
    ) -> (Vec<String>, Vec<String>) {
        let sock = handle.socket_id;
        self.unwatch(app, &sock);
        let mut seen = std::collections::HashSet::with_capacity(watched.len());
        let watched: Vec<String> = watched
            .into_iter()
            .filter(|w| seen.insert(w.clone()))
            .collect();
        let mut newly_watched = Vec::new();
        for w in &watched {
            let mut entry = self
                .watchers
                .entry((app.to_string(), w.clone()))
                .or_default();
            if entry.is_empty() {
                newly_watched.push(w.clone());
            }
            entry.insert(sock, handle.clone());
        }
        let online = watched
            .iter()
            .filter(|w| self.is_online(app, w))
            .cloned()
            .collect();
        self.watching.insert((app.to_string(), sock), watched);
        (online, newly_watched)
    }

    pub fn unwatch(&self, app: &str, socket_id: &SocketId) -> Vec<String> {
        let Some((_, watched)) = self.watching.remove(&(app.to_string(), *socket_id)) else {
            return Vec::new();
        };
        let mut now_empty = Vec::new();
        for w in watched {
            let key = (app.to_string(), w.clone());
            {
                let Some(mut set) = self.watchers.get_mut(&key) else {
                    continue;
                };
                set.remove(socket_id);
            }
            if self
                .watchers
                .remove_if(&key, |_, set| set.is_empty())
                .is_some()
            {
                now_empty.push(w);
            }
        }
        now_empty
    }

    pub fn watchers_of(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle> {
        self.watchers
            .get(&(app.to_string(), user_id.to_string()))
            .map(|e| e.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn local_bindings(&self) -> Vec<((String, String), Vec<SocketId>)> {
        self.users
            .iter()
            .filter(|e| !e.value().is_empty())
            .map(|e| {
                (
                    (e.key().0.clone(), e.key().1.clone()),
                    e.value().keys().cloned().collect(),
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::event::ServerEvent;
    use tokio::sync::mpsc;

    fn handle() -> (ConnectionHandle, mpsc::Receiver<Box<ServerEvent>>) {
        let (tx, rx) = mpsc::channel(1024);
        (
            ConnectionHandle {
                socket_id: SocketId::generate(),
                mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
            },
            rx,
        )
    }

    #[test]
    fn first_and_subsequent_signin_flags() {
        let r = UserRegistry::new();
        let (h1, _r1) = handle();
        let (h2, _r2) = handle();
        assert!(r.signin("app", "u", h1.clone()).first_for_user);
        assert!(!r.signin("app", "u", h2).first_for_user);
        assert!(r.is_online("app", "u"));
        assert_eq!(r.handles("app", "u").len(), 2);
    }

    #[test]
    fn signout_reports_last_and_clears() {
        let r = UserRegistry::new();
        let (h1, _r1) = handle();
        let (h2, _r2) = handle();
        let s1 = h1.socket_id;
        let s2 = h2.socket_id;
        r.signin("app", "u", h1);
        r.signin("app", "u", h2);
        assert!(!r.signout("app", "u", &s1).last_for_user);
        assert!(r.signout("app", "u", &s2).last_for_user);
        assert!(!r.is_online("app", "u"));
    }

    #[test]
    fn watch_returns_online_subset_and_watchers_resolve() {
        let r = UserRegistry::new();
        let (online_user, _o) = handle();
        r.signin("app", "b", online_user); // b is online; c is not
        let (watcher, _w) = handle();
        let sock = watcher.socket_id;
        let (online, _newly) = r.watch("app", watcher, vec!["b".into(), "c".into()]);
        assert_eq!(online, vec!["b".to_string()]); // only b currently online
        assert_eq!(r.watchers_of("app", "b").len(), 1);
        let _ = r.unwatch("app", &sock);
        assert!(r.watchers_of("app", "b").is_empty());
    }

    #[test]
    fn rewatch_replaces_prior_watchlist_without_leak() {
        let r = UserRegistry::new();
        let (watcher, _w) = handle();
        let sock = watcher.socket_id;
        // First watch covers a and b.
        r.watch("app", watcher.clone(), vec!["a".into(), "b".into()]);
        assert_eq!(r.watchers_of("app", "a").len(), 1);
        assert_eq!(r.watchers_of("app", "b").len(), 1);
        // Re-watch with a different set must DROP the stale a/b entries (only c remains).
        r.watch("app", watcher, vec!["c".into()]);
        assert!(
            r.watchers_of("app", "a").is_empty(),
            "stale watcher for a leaked"
        );
        assert!(
            r.watchers_of("app", "b").is_empty(),
            "stale watcher for b leaked"
        );
        assert_eq!(r.watchers_of("app", "c").len(), 1);
        // And a final unwatch clears everything.
        let _ = r.unwatch("app", &sock);
        assert!(r.watchers_of("app", "c").is_empty());
    }

    #[test]
    fn local_bindings_groups_per_user() {
        let r = UserRegistry::new();
        let (h1, _r1) = handle();
        let (h2, _r2) = handle();
        let (h3, _r3) = handle();
        let s1 = h1.socket_id;
        let s2 = h2.socket_id;
        let s3 = h3.socket_id;
        // Two sockets for user "u" and one for user "v", all under app "app".
        r.signin("app", "u", h1);
        r.signin("app", "u", h2);
        r.signin("app", "v", h3);

        // Grouped shape: exactly one (app, user) entry per user — no matter how
        // many sockets signed in — carrying every signed-in socket id, so the
        // Redis heartbeat batches one multi-field HSET per usr hash and the
        // (app, user) Strings never clone per socket.
        let mut got = r.local_bindings();
        got.sort();
        for (_, ids) in &mut got {
            ids.sort();
        }
        let mut u_ids = vec![s1, s2];
        u_ids.sort();
        let mut want = vec![
            (("app".to_string(), "u".to_string()), u_ids),
            (("app".to_string(), "v".to_string()), vec![s3]),
        ];
        want.sort();
        assert_eq!(
            got, want,
            "local_bindings must group every signed-in socket under its (app, user)"
        );
    }

    #[test]
    fn watch_unwatch_report_local_watcher_edges() {
        let r = UserRegistry::new();
        // First watcher of "b": its LOCAL watcher set goes 0→1, so "b" is newly_watched.
        let (w1, _r1) = handle();
        let sock1 = w1.socket_id;
        let (_online, newly) = r.watch("app", w1, vec!["b".into()]);
        assert!(
            newly.contains(&"b".to_string()),
            "first watcher of b must report b as newly_watched"
        );

        // A SECOND, different socket watching "b": the set is already non-empty
        // (1→2), so "b" must NOT be reported as newly_watched again.
        let (w2, _r2) = handle();
        let sock2 = w2.socket_id;
        let (_online2, newly2) = r.watch("app", w2, vec!["b".into()]);
        assert!(
            !newly2.contains(&"b".to_string()),
            "a second watcher of b must NOT re-report b as newly_watched"
        );

        // Unwatching one of the two watchers leaves a watcher behind (2→1): no 1→0 edge.
        let dropped1 = r.unwatch("app", &sock1);
        assert!(
            !dropped1.contains(&"b".to_string()),
            "b still has a watcher → must NOT report b as emptied"
        );

        // Unwatching the LAST watcher of "b" empties the set (1→0): "b" is reported.
        let dropped2 = r.unwatch("app", &sock2);
        assert!(
            dropped2.contains(&"b".to_string()),
            "the last watcher of b leaving must report b as emptied"
        );
        assert!(r.watchers_of("app", "b").is_empty());
    }
}
