use crate::channel::outcome::{PresenceJoin, PresenceLeave};
use crate::connection::handle::ConnectionHandle;
use crate::presence::member::PresenceMember;
use crate::protocol::event::{PresencePayload, ServerEvent};
use crate::protocol::socket_id::SocketId;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

struct Subscriber {
    handle: ConnectionHandle,
    member: Option<PresenceMember>,
}

struct PresenceUser {
    user_info: Value,
    conns: Vec<SocketId>,
}

#[derive(Default)]
pub struct ChannelState {
    subscribers: HashMap<SocketId, Arc<Subscriber>>,
    users: BTreeMap<String, PresenceUser>,
    roster_frame: OnceLock<Arc<str>>,
}

impl ChannelState {
    pub fn add(
        &mut self,
        channel: &str,
        handle: ConnectionHandle,
        member: Option<PresenceMember>,
    ) -> Option<PresenceJoin> {
        let socket_id = handle.socket_id;
        let _ = self.remove(&socket_id);
        let join = member.as_ref().map(|m| {
            let u = self
                .users
                .entry(m.user_id.clone())
                .or_insert_with(|| PresenceUser {
                    user_info: m.user_info.clone(),
                    conns: Vec::new(),
                });
            u.conns.push(socket_id);
            PresenceJoin {
                first_for_user: u.conns.len() == 1,
                roster_frame: Arc::from(""), // filled below after insert
                member: m.clone(),
            }
        });
        self.subscribers
            .insert(socket_id, Arc::new(Subscriber { handle, member }));
        if join.as_ref().is_some_and(|j| j.first_for_user) {
            self.roster_frame.take();
        }
        join.map(|mut j| {
            j.roster_frame = self.cached_roster_frame(channel);
            j
        })
    }

    pub fn remove(&mut self, socket_id: &SocketId) -> Option<PresenceLeave> {
        let sub = self.subscribers.remove(socket_id)?;
        let member = sub.member.clone()?;
        let oldest_left = match self.users.get_mut(&member.user_id) {
            Some(u) => {
                u.conns.retain(|s| s != socket_id);
                u.conns.first().copied()
            }
            None => None,
        };
        let last_for_user = oldest_left.is_none();
        match oldest_left {
            None => {
                self.users.remove(&member.user_id);
                self.roster_frame.take();
            }
            Some(oldest) => self.reseat_user_info(&member.user_id, oldest),
        }
        Some(PresenceLeave {
            last_for_user,
            user_id: member.user_id,
        })
    }

    fn reseat_user_info(&mut self, user_id: &str, oldest: SocketId) {
        let Some(info) = self
            .subscribers
            .get(&oldest)
            .and_then(|s| s.member.as_ref())
            .map(|m| m.user_info.clone())
        else {
            return;
        };
        let Some(user) = self.users.get_mut(user_id) else {
            return;
        };
        if user.user_info == info {
            return;
        }
        user.user_info = info;
        self.roster_frame.take();
    }

    pub fn subscription_count(&self) -> usize {
        self.subscribers.len()
    }

    /// Socket ids of every current subscriber. Used to enumerate local members for
    /// the membership TTL heartbeat (each gets its `expireAt` re-stamped in Redis).
    pub fn socket_ids(&self) -> Vec<SocketId> {
        self.subscribers.keys().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    pub fn user_count(&self) -> Option<usize> {
        if self.users.is_empty() {
            None
        } else {
            Some(self.users.len())
        }
    }

    fn roster(&self) -> PresencePayload {
        let hash: serde_json::Map<String, Value> = self
            .users
            .iter()
            .map(|(id, u)| (id.clone(), u.user_info.clone()))
            .collect();
        PresencePayload {
            count: self.users.len(),
            ids: self.users.keys().cloned().collect(),
            hash,
        }
    }

    pub(crate) fn cached_roster_frame(&self, channel: &str) -> Arc<str> {
        self.roster_frame
            .get_or_init(|| {
                Arc::from(
                    crate::protocol::wire::encode(
                        crate::protocol::wire::ACTIVE_VERSIONS[0],
                        &ServerEvent::SubscriptionSucceeded {
                            channel: channel.to_string(),
                            presence: Some(self.roster()),
                        },
                    )
                    .as_str(),
                )
            })
            .clone()
    }

    pub fn members(&self) -> Vec<PresenceMember> {
        self.users
            .iter()
            .map(|(id, u)| PresenceMember {
                user_id: id.clone(),
                user_info: u.user_info.clone(),
            })
            .collect()
    }

    pub fn fanout<'a>(&self, event: &ServerEvent, except: Option<&'a SocketId>) -> Fanout<'a> {
        let frame = crate::protocol::wire::encode_raw(event);
        let subscribers = self
            .subscribers
            .iter()
            .map(|(sid, sub)| (*sid, Arc::clone(sub)))
            .collect();
        Fanout {
            frame,
            subscribers,
            except,
        }
    }
}

pub struct Fanout<'a> {
    frame: Arc<str>,
    subscribers: Vec<(SocketId, Arc<Subscriber>)>,
    except: Option<&'a SocketId>,
}

impl Fanout<'_> {
    pub fn send(self) {
        for (sid, sub) in &self.subscribers {
            if Some(sid) == self.except {
                continue;
            }
            let _ = sub
                .handle
                .mailbox
                .send(ServerEvent::Raw(self.frame.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc;

    fn handle() -> ConnectionHandle {
        let (tx, _rx) = mpsc::channel(1024);
        ConnectionHandle {
            socket_id: SocketId::generate(),
            mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
        }
    }

    fn handle_with_rx() -> (ConnectionHandle, mpsc::Receiver<Box<ServerEvent>>) {
        let (tx, rx) = mpsc::channel(1024);
        (
            ConnectionHandle {
                socket_id: SocketId::generate(),
                mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
            },
            rx,
        )
    }

    fn member(user_id: &str) -> PresenceMember {
        PresenceMember {
            user_id: user_id.into(),
            user_info: serde_json::json!({"n": user_id}),
        }
    }

    /// Decode a cached `subscription_succeeded` frame's double-encoded `data`
    /// string into the roster JSON (`{"presence":{...}}`), asserting the frame
    /// is the expected event shape first.
    fn roster_json(frame: &str) -> serde_json::Value {
        let j: serde_json::Value = serde_json::from_str(frame).expect("frame must be JSON");
        assert_eq!(j["event"], "pusher_internal:subscription_succeeded");
        serde_json::from_str(j["data"].as_str().expect("data is a JSON string"))
            .expect("roster data must be JSON")
    }

    #[test]
    fn public_add_remove_counts() {
        let mut s = ChannelState::default();
        let h = handle();
        let sid = h.socket_id;
        assert!(s.add("c", h, None).is_none());
        assert_eq!(s.subscription_count(), 1);
        assert!(s.user_count().is_none());
        assert!(s.remove(&sid).is_none());
        assert!(s.is_empty());
    }

    /// `add` is idempotent per socket: a second `add` for a socket already in
    /// the channel REPLACES its membership. Without that the roster keeps the
    /// socket's earlier user forever — `remove` only ever clears the membership
    /// the last `add` recorded — and nothing below the ws layer prevents it.
    #[test]
    fn re_adding_a_socket_replaces_its_presence_membership() {
        let mut s = ChannelState::default();
        let h = handle();
        let sid = h.socket_id;
        let h_again = ConnectionHandle {
            socket_id: sid,
            mailbox: h.mailbox.clone(),
        };

        s.add("presence-x", h, Some(member("first")));
        s.add("presence-x", h_again, Some(member("second")));

        assert_eq!(s.subscription_count(), 1);
        assert_eq!(s.user_count(), Some(1), "the first user must not linger");

        let leave = s.remove(&sid).expect("presence member");
        assert_eq!(leave.user_id, "second");
        assert!(leave.last_for_user);
        assert_eq!(s.user_count(), None, "no roster entry may survive");
    }

    /// A duplicate `add` of the same socket and user leaves exactly the state a
    /// single `add` produced, join outcome included.
    #[test]
    fn re_adding_a_socket_unchanged_is_a_no_op() {
        let mut s = ChannelState::default();
        let h = handle();
        let sid = h.socket_id;
        let h_again = ConnectionHandle {
            socket_id: sid,
            mailbox: h.mailbox.clone(),
        };

        let first = s.add("presence-x", h, Some(member("u1"))).unwrap();
        let again = s.add("presence-x", h_again, Some(member("u1"))).unwrap();

        assert!(again.first_for_user);
        assert_eq!(
            roster_json(&again.roster_frame),
            roster_json(&first.roster_frame)
        );
        assert_eq!(s.subscription_count(), 1);
        assert_eq!(s.user_count(), Some(1));
    }

    #[test]
    fn presence_dedup_same_user_two_connections() {
        let mut s = ChannelState::default();
        let (h1, h2) = (handle(), handle());
        let (s1, s2) = (h1.socket_id, h2.socket_id);

        let j1 = s.add("presence-dedup", h1, Some(member("u1"))).unwrap();
        assert!(j1.first_for_user);
        assert_eq!(roster_json(&j1.roster_frame)["presence"]["count"], 1);

        let j2 = s.add("presence-dedup", h2, Some(member("u1"))).unwrap();
        assert!(
            !j2.first_for_user,
            "second connection of same user is not first"
        );
        assert_eq!(s.user_count(), Some(1));
        assert_eq!(s.subscription_count(), 2);

        let l1 = s.remove(&s1).unwrap();
        assert!(!l1.last_for_user, "user still has a connection");
        let l2 = s.remove(&s2).unwrap();
        assert!(l2.last_for_user);
        assert_eq!(l2.user_id, "u1");
        assert_eq!(s.user_count(), None);
    }

    #[test]
    fn broadcast_encodes_once_and_fans_out_raw() {
        let mut s = ChannelState::default();
        let (h1, mut rx1) = handle_with_rx();
        let (h2, mut rx2) = handle_with_rx();
        s.add("c", h1, None);
        s.add("c", h2, None);

        let original = ServerEvent::ChannelEvent {
            channel: "my-channel".into(),
            event: "my-event".into(),
            data: serde_json::json!({"x": 1}),
            user_id: None,
        };
        let expected = crate::protocol::wire::encode(7, &original);

        s.fanout(&original, None).send();

        for rx in [&mut rx1, &mut rx2] {
            match rx
                .try_recv()
                .map(|b| *b)
                .expect("subscriber received a frame")
            {
                ServerEvent::Raw(f) => assert_eq!(&*f, expected.as_str()),
                other => panic!("expected Raw, got {other:?}"),
            }
        }
    }

    #[test]
    fn broadcast_large_channel_delivers_to_all_and_excludes_sender() {
        let mut s = ChannelState::default();
        let n = 300;
        let mut rxs = Vec::with_capacity(n);
        let mut excluded_sid = None;
        for i in 0..n {
            let (h, rx) = handle_with_rx();
            if i == 0 {
                excluded_sid = Some(h.socket_id);
            }
            s.add("c", h, None);
            rxs.push((i, rx));
        }
        let except = excluded_sid.unwrap();

        let original = ServerEvent::ChannelEvent {
            channel: "big".into(),
            event: "ev".into(),
            data: serde_json::json!({"k": "v"}),
            user_id: None,
        };
        let expected = crate::protocol::wire::encode(7, &original);

        s.fanout(&original, Some(&except)).send();

        let mut delivered = 0;
        for (i, rx) in &mut rxs {
            match rx.try_recv().map(|b| *b) {
                Ok(ServerEvent::Raw(f)) => {
                    assert_eq!(&*f, expected.as_str());
                    delivered += 1;
                }
                Ok(other) => panic!("expected Raw, got {other:?}"),
                Err(_) if *i == 0 => {} // the excluded sender receives nothing
                Err(e) => panic!("subscriber {i} got no frame: {e:?}"),
            }
        }
        assert_eq!(
            delivered,
            n - 1,
            "every subscriber except `except` receives the frame exactly once"
        );
    }

    #[test]
    fn fanout_snapshot_is_the_guard_time_set_and_survives_later_mutation() {
        // F7 contract: the snapshot is taken under the registry shard guard and
        // the sends run after it is dropped — so a subscriber removed between
        // snapshot and send STILL receives the frame (the race the old
        // send-under-guard loop also allowed: removal could not complete before
        // the sends finished, but delivery was never conditioned on the entry
        // still being present). The NEXT fan-out must see the new membership:
        // removal invalidates the cached snapshot, which is rebuilt under the
        // next guard.
        let mut s = ChannelState::default();
        let (h1, mut rx1) = handle_with_rx();
        let (h2, mut rx2) = handle_with_rx();
        let s1 = h1.socket_id;
        s.add("c", h1, None);
        s.add("c", h2, None);

        let plan = s.fanout(&ServerEvent::Pong, None);
        s.remove(&s1); // unsubscribe lands between snapshot and send
        plan.send();

        for rx in [&mut rx1, &mut rx2] {
            match rx.try_recv().map(|b| *b) {
                Ok(ServerEvent::Raw(f)) => {
                    assert_eq!(&*f, crate::protocol::wire::encode(7, &ServerEvent::Pong))
                }
                other => panic!("expected Raw(Pong), got {other:?}"),
            }
        }

        // Snapshot after the mutation: exactly the remaining subscriber.
        s.fanout(&ServerEvent::Pong, None).send();
        assert!(rx1.try_recv().is_err(), "removed member gets nothing");
        assert!(matches!(
            rx2.try_recv().map(|b| *b),
            Ok(ServerEvent::Raw(_))
        ));
    }

    #[test]
    fn fanout_snapshot_excludes_subscriber_added_after_snapshot() {
        // Mirror of the remove-side contract above (add half): a subscriber
        // ADDED between snapshot and send is not in the guard-time set, so it
        // must NOT receive the pre-add frame — and the add resets the cached
        // snapshot, so the NEXT fan-out is rebuilt with the new member in.
        let mut s = ChannelState::default();
        let (h1, mut rx1) = handle_with_rx();
        s.add("c", h1, None);

        let plan = s.fanout(&ServerEvent::Pong, None);
        let (h2, mut rx2) = handle_with_rx();
        s.add("c", h2, None); // join lands between snapshot and send
        plan.send();

        // Guard-time set = {h1}: the pre-add frame went to h1 only.
        match rx1.try_recv().map(|b| *b) {
            Ok(ServerEvent::Raw(f)) => {
                assert_eq!(&*f, crate::protocol::wire::encode(7, &ServerEvent::Pong))
            }
            other => panic!("expected Raw(Pong), got {other:?}"),
        }
        assert!(
            rx2.try_recv().is_err(),
            "subscriber added after the snapshot must not receive the pre-add frame"
        );

        // Next fan-out rebuilds under the NEW membership: both receive.
        s.fanout(&ServerEvent::Ping, None).send();
        for rx in [&mut rx1, &mut rx2] {
            match rx.try_recv().map(|b| *b) {
                Ok(ServerEvent::Raw(f)) => {
                    assert_eq!(&*f, crate::protocol::wire::encode(7, &ServerEvent::Ping))
                }
                other => panic!("expected Raw(Ping), got {other:?}"),
            }
        }
    }

    #[test]
    fn roster_sorted_and_distinct() {
        let mut s = ChannelState::default();
        s.add("presence-sorted", handle(), Some(member("b")));
        s.add("presence-sorted", handle(), Some(member("a")));
        let data = roster_json(&s.cached_roster_frame("presence-sorted"));
        assert_eq!(
            data["presence"]["ids"],
            serde_json::json!(["a", "b"]),
            "ids come back sorted regardless of join order"
        );
        assert_eq!(data["presence"]["count"], 2);
    }

    /// F-5 contract: the roster frame encodes ONCE per membership GENERATION,
    /// not per join. Pointer identity (the 7.3 ptr-pin style) proves joins
    /// with no intervening user-set change share ONE allocation; a join that
    /// changes the user set produces a NEW frame; a rebuild of identical
    /// content produces equal BYTES in a fresh allocation.
    #[test]
    fn roster_frame_encodes_once_per_membership_generation() {
        let ch = "presence-once";
        let mut s = ChannelState::default();
        let j1 = s.add(ch, handle(), Some(member("u1"))).unwrap();
        // Second connection of u1: same user set → the SAME Arc (no re-encode).
        let ha = handle();
        let sa = ha.socket_id;
        let j2 = s.add(ch, ha, Some(member("u1"))).unwrap();
        assert!(
            Arc::ptr_eq(&j1.roster_frame, &j2.roster_frame),
            "joins within one membership generation must share one encoded frame"
        );
        // Partial leave (one of u1's two connections): the user set is
        // unchanged, so the cached frame survives untouched.
        s.remove(&sa);
        assert!(Arc::ptr_eq(&j1.roster_frame, &s.cached_roster_frame(ch)));
        // A NEW distinct user: new generation → new allocation, new bytes.
        let hb = handle();
        let sb = hb.socket_id;
        let j3 = s.add(ch, hb, Some(member("u2"))).unwrap();
        assert!(!Arc::ptr_eq(&j1.roster_frame, &j3.roster_frame));
        assert_ne!(&*j1.roster_frame, &*j3.roster_frame);
        // u2's LAST connection leaves: back to the {u1} generation — a FRESH
        // allocation (the old one was invalidated) carrying the SAME bytes as
        // the original {u1} frame.
        s.remove(&sb);
        let rebuilt = s.cached_roster_frame(ch);
        assert!(!Arc::ptr_eq(&j1.roster_frame, &rebuilt));
        assert_eq!(&*j1.roster_frame, &*rebuilt);
    }

    /// F-5 byte-equality pin: the cached frame must be EXACTLY a fresh
    /// `wire::encode` of the structured `SubscriptionSucceeded` event over an
    /// INDEPENDENTLY-built payload (hand-constructed ids/hash/count, joined in
    /// reverse order so the BTreeMap's incremental sort is exercised). This is
    /// the drift tripwire for the "share the serialization" guarantee — the
    /// cache has no serialization of its own to drift.
    #[test]
    fn cached_roster_frame_is_byte_identical_to_a_fresh_encode() {
        let ch = "presence-fresh";
        let mut hash = serde_json::Map::new();
        hash.insert("a".into(), serde_json::json!({"n":"a"}));
        hash.insert("b".into(), serde_json::json!({"n":"b"}));
        let expected = crate::protocol::wire::encode(
            7,
            &ServerEvent::SubscriptionSucceeded {
                channel: ch.into(),
                presence: Some(PresencePayload {
                    count: 2,
                    ids: vec!["a".into(), "b".into()],
                    hash,
                }),
            },
        );
        let mut s = ChannelState::default();
        s.add(ch, handle(), Some(member("b"))); // deliberately unsorted order
        let j = s.add(ch, handle(), Some(member("a"))).unwrap();
        assert_eq!(&*j.roster_frame, expected.as_str());
    }

    /// Golden roster bytes (F8 / Task 6.6; F-5 carries them as the cached
    /// frame): the `subscription_succeeded` frame the join carries must be
    /// EXACTLY these bytes — ids in byte-sorted order, `hash` keys in the SAME
    /// order (the roster walks `users` in its incrementally-maintained sorted
    /// order and serde_json's workspace `preserve_order` feature keeps that
    /// insertion order), `count` = distinct users, `data` double-encoded as a
    /// string. Members join deliberately OUT of sorted order with
    /// escaping-worthy content (quotes, backslash, emoji, nested
    /// nulls/bools, a capital-letter id that sorts before lowercase), plus a
    /// duplicate-user second connection whose DIFFERENT `user_info` must NOT
    /// leak into the roster (the first connection's info wins), a partial
    /// removal that must not change the roster while the user still has a
    /// connection, and a MIDDLE full removal that must restore the pre-join
    /// bytes. Literals captured from the pre-refactor encoder: any byte drift
    /// (field order, id order, number formatting, escaping) is a parity
    /// regression — including any drift the F-5 frame cache could introduce.
    #[test]
    fn golden_roster_bytes_across_joins_and_removals() {
        let ch = "presence-golden";
        let rich =
            serde_json::json!({"name":"A \"quoted\" \\ back","emoji":"🚀","arr":[1,2,null,true]});
        let nested = serde_json::json!({"twelve":12,"nested":{"x":[{"y":null}]}});
        let weird = "we\"ird\\";
        let m = |id: &str, info: Value| PresenceMember {
            user_id: id.into(),
            user_info: info,
        };
        let mut s = ChannelState::default();

        // 1 member.
        let j = s
            .add(ch, handle(), Some(m("zebra", serde_json::json!({"n":"z"}))))
            .unwrap();
        assert_eq!(
            &*j.roster_frame,
            r#"{"event":"pusher_internal:subscription_succeeded","channel":"presence-golden","data":"{\"presence\":{\"ids\":[\"zebra\"],\"hash\":{\"zebra\":{\"n\":\"z\"}},\"count\":1}}"}"#
        );

        // 2 members, joined out of order: ids come back sorted.
        let j = s.add(ch, handle(), Some(m("alpha", rich))).unwrap();
        assert_eq!(
            &*j.roster_frame,
            r#"{"event":"pusher_internal:subscription_succeeded","channel":"presence-golden","data":"{\"presence\":{\"ids\":[\"alpha\",\"zebra\"],\"hash\":{\"alpha\":{\"name\":\"A \\\"quoted\\\" \\\\ back\",\"emoji\":\"🚀\",\"arr\":[1,2,null,true]},\"zebra\":{\"n\":\"z\"}},\"count\":2}}"}"#
        );

        // 3 members: capital "Mid" sorts before the lowercase ids (byte order).
        let three = r#"{"event":"pusher_internal:subscription_succeeded","channel":"presence-golden","data":"{\"presence\":{\"ids\":[\"Mid\",\"alpha\",\"zebra\"],\"hash\":{\"Mid\":{\"twelve\":12,\"nested\":{\"x\":[{\"y\":null}]}},\"alpha\":{\"name\":\"A \\\"quoted\\\" \\\\ back\",\"emoji\":\"🚀\",\"arr\":[1,2,null,true]},\"zebra\":{\"n\":\"z\"}},\"count\":3}}"}"#;
        let j = s.add(ch, handle(), Some(m("Mid", nested))).unwrap();
        assert_eq!(&*j.roster_frame, three);

        // 4 members: an id that itself needs JSON escaping appears in `ids`
        // AND as a `hash` key, escaped identically in both.
        let hw = handle();
        let sid_w = hw.socket_id;
        let j = s
            .add(ch, hw, Some(m(weird, serde_json::json!({"w":1}))))
            .unwrap();
        let four = r#"{"event":"pusher_internal:subscription_succeeded","channel":"presence-golden","data":"{\"presence\":{\"ids\":[\"Mid\",\"alpha\",\"we\\\"ird\\\\\",\"zebra\"],\"hash\":{\"Mid\":{\"twelve\":12,\"nested\":{\"x\":[{\"y\":null}]}},\"alpha\":{\"name\":\"A \\\"quoted\\\" \\\\ back\",\"emoji\":\"🚀\",\"arr\":[1,2,null,true]},\"we\\\"ird\\\\\":{\"w\":1},\"zebra\":{\"n\":\"z\"}},\"count\":4}}"}"#;
        assert_eq!(&*j.roster_frame, four);

        // Second connection of an existing user: roster byte-identical (dedup;
        // the new connection's different user_info must not leak) — and the
        // SAME cached frame (one generation, no re-encode).
        let ha1 = handle();
        let sid_a1 = ha1.socket_id;
        let j = s
            .add(
                ch,
                ha1,
                Some(m("alpha", serde_json::json!({"ignored":true}))),
            )
            .unwrap();
        assert_eq!(&*j.roster_frame, four);
        assert_eq!(&*s.cached_roster_frame(ch), four);

        // Removing ONE of alpha's two connections: roster still byte-identical.
        s.remove(&sid_a1);
        assert_eq!(&*s.cached_roster_frame(ch), four);

        // Removing a MIDDLE id (`weird`, its user's last connection): the
        // remaining order is exactly the 3-member bytes from before it joined.
        s.remove(&sid_w);
        assert_eq!(&*s.cached_roster_frame(ch), three);
    }

    /// The roster's `user_info` for a user always belongs to a LIVE connection of that
    /// user — the oldest. Its departure re-seats the entry on the next-oldest, and the
    /// memoised roster frame must be invalidated with it or the bytes go stale.
    #[test]
    fn roster_reseats_user_info_when_the_oldest_connection_leaves() {
        let ch = "presence-reseat";
        let m = |info: Value| PresenceMember {
            user_id: "u1".into(),
            user_info: info,
        };
        let mut s = ChannelState::default();

        let (h_old, h_new) = (handle(), handle());
        let (sid_old, sid_new) = (h_old.socket_id, h_new.socket_id);
        let j_old = s.add(ch, h_old, Some(m(json!({"name":"Old"})))).unwrap();
        let j_new = s.add(ch, h_new, Some(m(json!({"name":"New"})))).unwrap();
        assert_eq!(
            roster_json(&j_new.roster_frame)["presence"]["hash"]["u1"],
            json!({"name":"Old"}),
            "a second connection does not displace the oldest live connection's info"
        );
        assert!(
            Arc::ptr_eq(&j_old.roster_frame, &j_new.roster_frame),
            "the dedup join must share the cached frame"
        );

        s.remove(&sid_old);
        let reseated = s.cached_roster_frame(ch);
        assert_eq!(
            roster_json(&reseated)["presence"]["hash"]["u1"],
            json!({"name":"New"}),
            "with the seeding connection gone the roster must carry the survivor's info"
        );
        assert!(
            !Arc::ptr_eq(&j_old.roster_frame, &reseated),
            "the re-seat ends the roster generation: the stale frame must not be served"
        );
        assert_eq!(
            s.members(),
            vec![PresenceMember {
                user_id: "u1".into(),
                user_info: json!({"name":"New"}),
            }],
            "the REST members view reads the same re-seated info"
        );

        let leave = s.remove(&sid_new).unwrap();
        assert!(
            leave.last_for_user,
            "u1's last connection leaving is the edge"
        );
        assert_eq!(s.user_count(), None);
    }

    /// Three connections of one user: the roster follows JOIN order, showing the oldest
    /// survivor at every step — never the newest, never a departed connection's.
    #[test]
    fn roster_follows_join_order_across_successive_departures() {
        let ch = "presence-order";
        let m = |info: Value| PresenceMember {
            user_id: "u1".into(),
            user_info: info,
        };
        let mut s = ChannelState::default();

        let (h1, h2, h3) = (handle(), handle(), handle());
        let (s1, s2) = (h1.socket_id, h2.socket_id);
        s.add(ch, h1, Some(m(json!({"n": 1}))));
        s.add(ch, h2, Some(m(json!({"n": 2}))));
        s.add(ch, h3, Some(m(json!({"n": 3}))));

        s.remove(&s1);
        assert_eq!(
            roster_json(&s.cached_roster_frame(ch))["presence"]["hash"]["u1"],
            json!({"n": 2}),
            "the second connection, not the newest, inherits the roster entry"
        );
        s.remove(&s2);
        assert_eq!(
            roster_json(&s.cached_roster_frame(ch))["presence"]["hash"]["u1"],
            json!({"n": 3}),
            "the last survivor's info takes over"
        );
    }

    /// A departure that leaves the roster bytes unchanged must NOT invalidate the cached
    /// frame — the memoisation stays exactly as tight as the generation it tracks.
    #[test]
    fn identical_user_info_survivor_keeps_the_cached_roster_frame() {
        let ch = "presence-same";
        let m = || PresenceMember {
            user_id: "u1".into(),
            user_info: json!({"name":"Same"}),
        };
        let mut s = ChannelState::default();

        let (h1, h2) = (handle(), handle());
        let s1 = h1.socket_id;
        let j = s.add(ch, h1, Some(m())).unwrap();
        s.add(ch, h2, Some(m()));

        s.remove(&s1);
        assert!(
            Arc::ptr_eq(&j.roster_frame, &s.cached_roster_frame(ch)),
            "an unchanged roster keeps its one encode"
        );
    }
    /// The empty roster shape: empty `ids` array, empty `hash` object, count 0.
    /// The node-local cache never ships this (a joiner is always in its own
    /// roster); this pins the ENCODER's empty-payload arm, still reachable via
    /// the bridge's best-effort cluster fallback.
    #[test]
    fn golden_roster_bytes_empty() {
        assert_eq!(
            crate::protocol::wire::encode(
                7,
                &ServerEvent::SubscriptionSucceeded {
                    channel: "presence-golden".into(),
                    presence: Some(PresencePayload::default()),
                }
            ),
            r#"{"event":"pusher_internal:subscription_succeeded","channel":"presence-golden","data":"{\"presence\":{\"ids\":[],\"hash\":{},\"count\":0}}"}"#
        );
    }
}
