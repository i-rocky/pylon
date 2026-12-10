use super::*;

pub(super) fn handle_frames(
    poll: &Poll,
    entry: &mut Entry,
    cfg: &WorkerConfig,
    now_ns: u64,
) -> Action {
    let result = entry.conn.read_frames(&mut entry.inbuf, cfg.max_payload);
    entry.conn.set_frame_buffer_bytes(entry.inbuf.len());
    let frames = match result {
        Ok(frames) => frames,
        Err(ConnError::Closed) | Err(ConnError::Protocol(_)) => return Action::Close,
    };

    let count = frames.len() as u32;
    if count > 0 && !entry.frames.take_at_ns(now_ns, count) {
        if let Some(slot) = &cfg.frame_limited_slot {
            slot.fetch_add(1, Ordering::Relaxed);
        }
        tracing::debug!(count, "inbound frame rate limit exceeded; closing 4100");
        return close_frame_flood(poll, entry, now_ns);
    }

    let action = match &cfg.mode {
        #[cfg(test)]
        Mode::Echo => echo_frames(poll, entry, frames, now_ns),
        Mode::Dispatch(_) => dispatch_frames(poll, entry, frames, cfg.max_message_bytes, now_ns),
    };
    if action == Action::Keep && entry.conn.tls_wants_write() && !entry.conn.writable_armed() {
        return flush_and_arm(poll, entry, now_ns);
    }
    action
}

#[cfg(test)]
pub(super) fn echo_frames(
    poll: &Poll,
    entry: &mut Entry,
    frames: Vec<frame::Frame>,
    now_ns: u64,
) -> Action {
    let mut wrote = false;
    for f in frames {
        match f.opcode {
            OpCode::Text | OpCode::Binary | OpCode::Continuation => {
                let mut out = BytesMut::new();
                frame::encode(&mut out, f.fin, f.opcode, &f.payload);
                let _ = entry.conn.queue(out.freeze(), now_ns);
                wrote = true;
            }
            OpCode::Ping => {
                let mut out = BytesMut::new();
                frame::encode(&mut out, true, OpCode::Pong, &f.payload);
                let _ = entry.conn.queue(out.freeze(), now_ns);
                wrote = true;
            }
            OpCode::Pong => {}
            OpCode::Close => return Action::Close,
        }
    }

    if wrote {
        flush_and_arm(poll, entry, now_ns)
    } else {
        Action::Keep
    }
}

pub(super) fn open_text_fragment(payload: &[u8], max_message_bytes: usize) -> Fragment {
    if payload.len() > max_message_bytes {
        tracing::trace!(
            assembled = payload.len(),
            max_message_bytes,
            "dropping oversize fragmented message"
        );
        return Fragment::Oversize;
    }
    Fragment::Text(payload.to_vec())
}

pub(super) fn dispatch_frames(
    poll: &Poll,
    entry: &mut Entry,
    frames: Vec<frame::Frame>,
    max_message_bytes: usize,
    now_ns: u64,
) -> Action {
    for f in frames {
        match f.opcode {
            OpCode::Text if entry.fragment.is_some() => {
                return close_fragment_violation(
                    poll,
                    entry,
                    now_ns,
                    "data frame interleaved with a fragmented message",
                );
            }
            OpCode::Binary
                if matches!(entry.fragment, Some(Fragment::Text(_) | Fragment::Oversize)) =>
            {
                return close_fragment_violation(
                    poll,
                    entry,
                    now_ns,
                    "data frame interleaved with a fragmented message",
                );
            }
            OpCode::Text if !f.fin => {
                entry.set_fragment(Some(open_text_fragment(&f.payload, max_message_bytes)));
            }
            OpCode::Text => {
                if dispatch_text_message(poll, entry, &f.payload, now_ns) == Action::Close {
                    return Action::Close;
                }
            }
            OpCode::Binary => {
                if !f.fin && entry.fragment.is_none() {
                    entry.set_fragment(Some(Fragment::Binary));
                }
            }
            OpCode::Continuation => {
                let Some(fragment) = entry.take_fragment() else {
                    return close_fragment_violation(
                        poll,
                        entry,
                        now_ns,
                        "continuation frame without a fragmented message",
                    );
                };
                match fragment {
                    ignored @ (Fragment::Binary | Fragment::Oversize) => {
                        if !f.fin {
                            entry.set_fragment(Some(ignored));
                        }
                    }
                    Fragment::Text(mut buf) => {
                        let assembled = buf.len().saturating_add(f.payload.len());
                        if assembled > max_message_bytes {
                            tracing::trace!(
                                assembled,
                                max_message_bytes,
                                "dropping oversize fragmented message"
                            );
                            if !f.fin {
                                entry.set_fragment(Some(Fragment::Oversize));
                            }
                            continue;
                        }
                        buf.extend_from_slice(&f.payload);
                        if f.fin {
                            if dispatch_text_message(poll, entry, &buf, now_ns) == Action::Close {
                                return Action::Close;
                            }
                        } else {
                            entry.set_fragment(Some(Fragment::Text(buf)));
                        }
                    }
                }
            }
            OpCode::Ping => {
                let mut out = BytesMut::new();
                frame::encode(&mut out, true, OpCode::Pong, &f.payload);
                let _ = entry.conn.queue(out.freeze(), now_ns);
                if flush_and_arm(poll, entry, now_ns) == Action::Close {
                    return Action::Close;
                }
            }
            OpCode::Pong => {}
            OpCode::Close => {
                return close_handshake_reply(poll, entry, &f.payload, now_ns);
            }
        }
    }

    drain_session(poll, entry, now_ns).action
}

pub(super) fn dispatch_text_message(
    poll: &Poll,
    entry: &mut Entry,
    payload: &[u8],
    now_ns: u64,
) -> Action {
    let text = match std::str::from_utf8(payload) {
        Ok(t) => t,
        Err(_) => return close_invalid_utf8(poll, entry, now_ns),
    };
    let Some(session) = entry.session.as_mut() else {
        return if entry.pending_establish.is_some() {
            Action::Keep
        } else {
            Action::Close
        };
    };
    match session.codec.decode(text) {
        Ok(cmd) => dispatch_command(session, cmd),
        Err(e) => {
            tracing::trace!("dropping malformed client frame: {e}");
        }
    }
    Action::Keep
}

pub(super) fn close_fragment_violation(
    poll: &Poll,
    entry: &mut Entry,
    now_ns: u64,
    reason: &str,
) -> Action {
    entry.set_fragment(None);
    queue_close_frame(entry, 1002, reason, now_ns);
    let _ = flush_and_arm(poll, entry, now_ns);
    Action::Close
}

pub(super) fn close_invalid_utf8(poll: &Poll, entry: &mut Entry, now_ns: u64) -> Action {
    entry.set_fragment(None);
    queue_close_frame(entry, 1007, "invalid UTF-8 in a text message", now_ns);
    let _ = flush_and_arm(poll, entry, now_ns);
    Action::Close
}

pub(super) fn close_frame_flood(poll: &Poll, entry: &mut Entry, now_ns: u64) -> Action {
    entry.set_fragment(None);
    queue_close_frame(entry, 4100, "Inbound frame rate limit exceeded", now_ns);
    let _ = flush_and_arm(poll, entry, now_ns);
    Action::Close
}

pub(super) fn close_handshake_reply(
    poll: &Poll,
    entry: &mut Entry,
    payload: &[u8],
    now_ns: u64,
) -> Action {
    queue_close_frame(entry, echo_close_code(payload), "", now_ns);
    let _ = flush_and_arm(poll, entry, now_ns);
    Action::Close
}

pub(super) fn echo_close_code(payload: &[u8]) -> u16 {
    if payload.len() >= 2 {
        let code = u16::from_be_bytes([payload[0], payload[1]]);
        if (1000..=4999).contains(&code) && !matches!(code, 1005 | 1006 | 1015) {
            return code;
        }
    }
    1000
}

pub(super) fn dispatch_command(session: &mut Session, cmd: ClientCommand) {
    futures_executor::block_on(session.ctx.dispatch(cmd));
}

pub(super) struct DrainResult {
    action: Action,
    wrote: bool,
    subs_changed: bool,
}

pub(super) fn drain_session(poll: &Poll, entry: &mut Entry, now_ns: u64) -> DrainResult {
    let Some(session) = entry.session.as_mut() else {
        return DrainResult {
            action: Action::Keep,
            wrote: false,
            subs_changed: false,
        };
    };

    let mut close_after = false;
    let mut wrote = false;
    let mut subs_changed = false;
    let mut text = String::with_capacity(256);
    while let Ok(ev) = session.rx.try_recv() {
        match *ev {
            ServerEvent::Close { code, reason } => {
                let mut out = BytesMut::new();
                let mut frame_body = Vec::with_capacity(2 + reason.len());
                frame_body.extend_from_slice(&code.to_be_bytes());
                frame_body.extend_from_slice(reason.as_bytes());
                frame::encode(&mut out, true, OpCode::Close, &frame_body);
                let _ = entry.conn.queue(out.freeze(), now_ns);
                wrote = true;
                close_after = true;
                break;
            }
            other => {
                if let ServerEvent::SubscriptionError { channel, .. } = &other {
                    if session.ctx.subscribed.remove(channel) {
                        subs_changed = true;
                    }
                    session.ctx.presence_membership.remove(channel);
                }
                text.clear();
                session.codec.encode_into(&other, &mut text);
                let mut out = BytesMut::new();
                frame::encode_text(&mut out, text.as_bytes());
                let _ = entry.conn.queue(out.freeze(), now_ns);
                wrote = true;
            }
        }
    }

    if !close_after
        && session
            .ctx
            .mailbox_notify
            .as_ref()
            .is_some_and(|n| n.force_close.load(Ordering::Acquire))
    {
        let reason = "You got disconnected by the app.";
        let mut out = BytesMut::new();
        let mut frame_body = Vec::with_capacity(2 + reason.len());
        frame_body.extend_from_slice(&4009u16.to_be_bytes());
        frame_body.extend_from_slice(reason.as_bytes());
        frame::encode(&mut out, true, OpCode::Close, &frame_body);
        let _ = entry.conn.queue(out.freeze(), now_ns);
        wrote = true;
        close_after = true;
    }

    let action = if (wrote && flush_and_arm(poll, entry, now_ns) == Action::Close) || close_after {
        Action::Close
    } else {
        Action::Keep
    };
    DrainResult {
        action,
        wrote,
        subs_changed,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_dirty_sessions(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    dirty_rx: &std::sync::mpsc::Receiver<usize>,
    dirty_set: &mut HashSet<usize>,
    local_subs: &mut LocalSubs,
    wheel: &mut TimerWheel,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
    codel_total: &mut u64,
    drophead_total: &mut u64,
    now_ns: u64,
    conn_counts: &Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: &Arc<AppRegistry>,
    node_conns: &Arc<AtomicUsize>,
    cluster: &Option<crate::cluster::bridge::ClusterHandle>,
) -> bool {
    dirty_set.clear();
    while let Ok(tok) = dirty_rx.try_recv() {
        dirty_set.insert(tok);
    }
    if dirty_set.is_empty() {
        return false;
    }

    let mut wrote_any = false;
    for &key in dirty_set.iter() {
        match conns.get(key) {
            Some(e) if e.session.is_some() && e.conn.state == ConnState::Open => {}
            _ => continue,
        }
        #[cfg(any(test, feature = "test-hooks"))]
        SELECTIVE_DRAIN_VISITS.fetch_add(1, Ordering::Relaxed);
        let result = drain_session(poll, &mut conns[key], now_ns);
        wrote_any |= result.wrote;
        fold_delta(conns, key, inflight_bytes, outbound_bytes);
        fold_codel(conns, key, codel_total);
        fold_drophead(conns, key, drophead_total);
        if result.action == Action::Close {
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
            continue;
        }
        if result.subs_changed {
            if let Some(entry) = conns.get_mut(key) {
                if let Some(session) = entry.session.as_mut() {
                    reconcile_membership(session, key, local_subs);
                }
            }
        }
    }
    dirty_set.clear();
    wrote_any
}
