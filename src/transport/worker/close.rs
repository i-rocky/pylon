use super::*;

pub(super) fn queue_ping(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    now_ns: u64,
) -> Option<Action> {
    let entry = conns.get_mut(key)?;
    let session = entry.session.as_mut()?;
    if entry.conn.state != ConnState::Open {
        return None;
    }
    let mut text = String::new();
    session.codec.encode_into(&ServerEvent::Ping, &mut text);
    let mut out = BytesMut::new();
    frame::encode_text(&mut out, text.as_bytes());
    let _ = entry.conn.queue(out.freeze(), now_ns);
    Some(flush_and_arm(poll, entry, now_ns))
}

pub(super) fn queue_close_frame(entry: &mut Entry, code: u16, reason: &str, now_ns: u64) {
    let mut frame_body = Vec::with_capacity(2 + reason.len());
    frame_body.extend_from_slice(&code.to_be_bytes());
    frame_body.extend_from_slice(reason.as_bytes());
    let mut out = BytesMut::new();
    frame::encode(&mut out, true, OpCode::Close, &frame_body);
    let _ = entry.conn.queue(out.freeze(), now_ns);
}

pub(super) fn send_close_reply(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    code: u16,
    reason: &str,
    now_ns: u64,
) -> Action {
    let Some(entry) = conns.get_mut(key) else {
        return Action::Close;
    };
    queue_close_frame(entry, code, reason, now_ns);
    flush_and_arm(poll, entry, now_ns)
}

pub(super) fn send_close_4201(poll: &Poll, conns: &mut slab::Slab<Entry>, key: usize, now_ns: u64) {
    send_close_reply(
        poll,
        conns,
        key,
        4201,
        "Pong reply not received: ping was sent to the client, but no reply was received",
        now_ns,
    );
}

pub(super) fn send_close_4200(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    now_ns: u64,
) -> Action {
    send_close_reply(
        poll,
        conns,
        key,
        4200,
        "Server is shutting down; please reconnect",
        now_ns,
    )
}

pub(super) fn send_close_4202(poll: &Poll, conns: &mut slab::Slab<Entry>, key: usize, now_ns: u64) {
    send_close_reply(
        poll,
        conns,
        key,
        4202,
        crate::protocol::error::PusherError::max_lifetime()
            .message
            .as_str(),
        now_ns,
    );
}

pub(super) fn queue_lifetime_error(conns: &mut slab::Slab<Entry>, key: usize, now_ns: u64) {
    let Some(entry) = conns.get_mut(key) else {
        return;
    };
    let error = crate::protocol::error::PusherError::max_lifetime();
    let mut text = String::new();
    match entry.session.as_ref() {
        Some(session) => session
            .codec
            .encode_into(&ServerEvent::Error(error), &mut text),
        None => {
            text.push_str(
                &serde_json::json!({
                    "event": "pusher:error",
                    "data": { "code": error.code, "message": error.message }
                })
                .to_string(),
            );
        }
    }
    let mut out = BytesMut::new();
    frame::encode_text(&mut out, text.as_bytes());
    let _ = entry.conn.queue(out.freeze(), now_ns);
}

pub(super) fn queue_shutdown_error(conns: &mut slab::Slab<Entry>, key: usize, now_ns: u64) {
    let Some(entry) = conns.get_mut(key) else {
        return;
    };
    let mut text = String::new();
    match entry.session.as_ref() {
        Some(session) => session.codec.encode_into(
            &ServerEvent::Error(crate::protocol::error::PusherError::new(
                4200,
                "Server is shutting down; please reconnect",
            )),
            &mut text,
        ),
        None => {
            text.push_str(
                &serde_json::json!({
                    "event": "pusher:error",
                    "data": { "code": 4200_u16, "message": "Server is shutting down; please reconnect" }
                })
                .to_string(),
            );
        }
    }
    let mut out = BytesMut::new();
    frame::encode_text(&mut out, text.as_bytes());
    let _ = entry.conn.queue(out.freeze(), now_ns);
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_close_connection(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    now_ns: u64,
    local_subs: &mut LocalSubs,
    wheel: &mut TimerWheel,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
    codel_total: &mut u64,
    drophead_total: &mut u64,
    conn_counts: &Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: &Arc<AppRegistry>,
    node_conns: &Arc<AtomicUsize>,
    cluster: &Option<crate::cluster::bridge::ClusterHandle>,
) {
    let is_open_session = conns
        .get(key)
        .is_some_and(|e| e.conn.state == ConnState::Open && e.session.is_some());
    if !is_open_session {
        remove(
            poll,
            conns,
            key,
            local_subs,
            wheel,
            inflight_bytes,
            outbound_bytes,
            conn_counts,
            app_registry,
            node_conns,
            cluster,
        );
        return;
    }
    queue_shutdown_error(conns, key, now_ns);
    let action = send_close_4200(poll, conns, key, now_ns);
    fold_delta(conns, key, inflight_bytes, outbound_bytes);
    fold_codel(conns, key, codel_total);
    fold_drophead(conns, key, drophead_total);
    if action == Action::Close {
        remove(
            poll,
            conns,
            key,
            local_subs,
            wheel,
            inflight_bytes,
            outbound_bytes,
            conn_counts,
            app_registry,
            node_conns,
            cluster,
        );
    }
}
