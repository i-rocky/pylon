use super::*;

pub(super) fn arm_lifetime(wheel: &mut TimerWheel, env: &DispatchEnv, key: usize, now_ms: u64) {
    if env.max_conn_lifetime_secs > 0 {
        let deadline_ms = now_ms.saturating_add(env.max_conn_lifetime_secs.saturating_mul(1000));
        wheel.arm_lifetime(key, deadline_ms);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_handshake(
    poll: &Poll,
    entry: &mut Entry,
    key: usize,
    cfg: &WorkerConfig,
    now_ns: u64,
    dirty_tx: &std::sync::mpsc::Sender<usize>,
    mailbox_waker: &Arc<mio::Waker>,
    resolved_tx: &std::sync::mpsc::Sender<ResolvedApp>,
    next_gen: &mut u64,
    wheel: &mut TimerWheel,
) -> Action {
    match entry.conn.drain_head_bytes(&mut entry.inbuf) {
        DrainStatus::Closed => return Action::Close,
        DrainStatus::Ok | DrainStatus::NeedsWrite => {}
    }

    match handshake::read_head(&entry.inbuf, cfg.max_head_bytes) {
        HeadResult::NeedMore => arm_handshake_interest(poll, entry, now_ns),
        HeadResult::WsUpgrade { key: ws_key, path } => {
            let response = handshake::accept_response(&ws_key).into_boxed_slice();
            let _ = entry.conn.queue(Bytes::from(response), now_ns);
            entry.inbuf.clear();
            entry.conn.state = ConnState::Open;

            if let Some(env) = cfg.mode.dispatch_env() {
                let notify = MailboxNotify {
                    token: key,
                    dirty: dirty_tx.clone(),
                    waker: mailbox_waker.clone(),
                    force_close: Arc::new(AtomicBool::new(false)),
                };
                use crate::protocol::error::PusherError;
                let (app_key, protocol, version) = parse_app_path(&path);
                let codec =
                    match negotiate(protocol.as_deref(), version.as_deref(), env.strict_protocol) {
                        Ok(c) => c,
                        Err(error) => {
                            queue_reject(entry, &Reject { error, codec: None }, now_ns);
                            let _ = flush_and_arm(poll, entry, now_ns);
                            return Action::Close;
                        }
                    };
                let app_key = match app_key {
                    Some(key) => key,
                    None => {
                        queue_reject(
                            entry,
                            &Reject {
                                error: PusherError::path_not_found(),
                                codec: Some(codec),
                            },
                            now_ns,
                        );
                        let _ = flush_and_arm(poll, entry, now_ns);
                        return Action::Close;
                    }
                };
                let resolved = match env.apps.by_key_cached(&app_key) {
                    Some(Ok(crate::app::AppLookup::Found(app))) => {
                        finish_establish(env, app, codec, notify, cfg.mailbox_dropped_slot.clone())
                    }
                    Some(Ok(crate::app::AppLookup::Disabled)) => Err(Reject {
                        error: PusherError::app_disabled(),
                        codec: Some(codec),
                    }),
                    Some(Ok(crate::app::AppLookup::NotFound)) => Err(Reject {
                        error: PusherError::app_not_found(),
                        codec: Some(codec),
                    }),
                    Some(Err(e)) => {
                        tracing::warn!(key = %app_key, error = %e, "app probe failed");
                        Err(Reject {
                            error: PusherError::backend_unavailable(),
                            codec: Some(codec),
                        })
                    }
                    None => {
                        let gen = *next_gen;
                        *next_gen = next_gen.wrapping_add(1);
                        entry.pending_establish = Some(PendingEstablish {
                            key: app_key.clone(),
                            codec,
                            notify,
                            mailbox_dropped: cfg.mailbox_dropped_slot.clone(),
                            gen,
                        });
                        let apps = env.apps.clone();
                        let tx = resolved_tx.clone();
                        let waker = mailbox_waker.clone();
                        let token = key;
                        let lookup_key = app_key;
                        env.runtime.spawn(async move {
                            let result = apps.by_key(&lookup_key).await;
                            let _ = tx.send(ResolvedApp { token, gen, result });
                            let _ = waker.wake();
                        });
                        return flush_and_arm(poll, entry, now_ns);
                    }
                };
                match resolved {
                    Ok(session) => {
                        let established = ServerEvent::ConnectionEstablished {
                            socket_id: session.ctx.socket_id,
                            activity_timeout: env.activity_timeout,
                        };
                        let mut text = String::new();
                        session.codec.encode_into(&established, &mut text);
                        let mut out = BytesMut::new();
                        frame::encode_text(&mut out, text.as_bytes());
                        let _ = entry.conn.queue(out.freeze(), now_ns);
                        entry.session = Some(session);
                        wheel.clear_handshake(key);
                        arm_lifetime(wheel, env, key, now_ns / 1_000_000);
                    }
                    Err(reject) => {
                        queue_reject(entry, &reject, now_ns);
                        let _ = flush_and_arm(poll, entry, now_ns);
                        return Action::Close;
                    }
                }
            }

            flush_and_arm(poll, entry, now_ns)
        }
        HeadResult::Rest { .. } => {
            if cfg.rest_handoff.is_some() {
                Action::Handoff(entry.inbuf.to_vec())
            } else {
                Action::Close
            }
        }
        HeadResult::TooManyHeaders => {
            tracing::debug!(
                limit = handshake::MAX_HEADERS,
                head_bytes = entry.inbuf.len(),
                "rejecting request head with too many header fields (431)"
            );
            let response = handshake::header_fields_too_large_response().into_boxed_slice();
            let _ = entry.conn.queue(Bytes::from(response), now_ns);
            let _ = flush_and_arm(poll, entry, now_ns);
            Action::Close
        }
        HeadResult::Bad(reason) => {
            tracing::debug!(reason, "closing connection with a bad request head");
            Action::Close
        }
    }
}

pub(super) struct Reject {
    error: crate::protocol::error::PusherError,
    codec: Option<Box<dyn Codec>>,
}

pub(super) fn finish_establish(
    env: &Arc<DispatchEnv>,
    app: Arc<App>,
    codec: Box<dyn Codec>,
    notify: MailboxNotify,
    mailbox_dropped: Option<Arc<AtomicU64>>,
) -> Result<Session, Reject> {
    use crate::protocol::error::PusherError;

    let node_n = env.node_conns.fetch_add(1, Ordering::SeqCst);
    if env.max_connections != 0 && node_n >= env.max_connections {
        env.node_conns.fetch_sub(1, Ordering::SeqCst);
        return Err(Reject {
            error: PusherError::server_over_capacity(),
            codec: Some(codec),
        });
    }

    if env.saturated.as_ref().is_some_and(|s| s.is_saturated()) {
        env.node_conns.fetch_sub(1, Ordering::SeqCst);
        return Err(Reject {
            error: PusherError::server_over_capacity(),
            codec: Some(codec),
        });
    }

    // Perform `fetch_add(1)` while still holding the DashMap shard guard so a
    // concurrent `remove()` cannot observe `0` and delete this `Arc` out from
    // under us (which would orphan our increment and bypass `app.capacity`).
    let (counter, current) = {
        let entry = env
            .conn_counts
            .entry(app.id.clone())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)));
        let counter = entry.value().clone();
        let current = counter.fetch_add(1, Ordering::SeqCst);
        (counter, current)
    };
    if app.capacity != 0 && current >= app.capacity as usize {
        counter.fetch_sub(1, Ordering::SeqCst);
        env.node_conns.fetch_sub(1, Ordering::SeqCst);
        return Err(Reject {
            error: PusherError::over_capacity(),
            codec: Some(codec),
        });
    }

    let mut cluster_admitted = false;
    if app.capacity != 0 {
        if let Some(bridge) = env.cluster.as_ref() {
            match bridge.admit_app(&app.id, app.capacity) {
                Some(true) => cluster_admitted = true,
                Some(false) => {
                    counter.fetch_sub(1, Ordering::SeqCst);
                    env.node_conns.fetch_sub(1, Ordering::SeqCst);
                    return Err(Reject {
                        error: PusherError::over_capacity(),
                        codec: Some(codec),
                    });
                }
                None => {}
            }
        }
    }

    let socket_id = SocketId::generate();
    let (tx, rx) = mpsc::channel::<Box<ServerEvent>>(env.mailbox_capacity.max(1));
    let ctx = ConnectionContext {
        app,
        socket_id,
        self_tx: tx,
        adapter: env.adapter.clone(),
        client_event_rate: crate::ws::rate::RateWindow::new(
            env.limits.max_client_events_per_second,
        ),
        limits: env.limits,
        subscribed: HashSet::new(),
        user: None,
        webhooks: env.webhooks.clone(),
        presence_membership: HashMap::new(),
        saturated: env.saturated.clone(),
        clustered: env.clustered,
        mailbox_notify: Some(notify),
        mailbox_dropped,
        capabilities: codec.capabilities(),
    };

    env.app_registry.insert(&ctx.app.id, ctx.handle());

    Ok(Session {
        ctx,
        rx,
        codec,
        conn_count: counter,
        subs: HashSet::new(),
        cluster_admitted,
    })
}

pub(super) fn queue_reject(entry: &mut Entry, reject: &Reject, now_ns: u64) {
    let mut text = String::new();
    match &reject.codec {
        Some(c) => c.encode_into(&ServerEvent::Error(reject.error.clone()), &mut text),
        None => {
            text.push_str(
                &serde_json::json!({
                    "event": "pusher:error",
                    "data": { "code": reject.error.code, "message": reject.error.message }
                })
                .to_string(),
            );
        }
    }
    let mut out = BytesMut::new();
    frame::encode_text(&mut out, text.as_bytes());
    let _ = entry.conn.queue(out.freeze(), now_ns);

    let reason = &reject.error.message;
    let mut frame_body = Vec::with_capacity(2 + reason.len());
    frame_body.extend_from_slice(&reject.error.code.to_be_bytes());
    frame_body.extend_from_slice(reason.as_bytes());
    let mut close_out = BytesMut::new();
    frame::encode(&mut close_out, true, OpCode::Close, &frame_body);
    let _ = entry.conn.queue(close_out.freeze(), now_ns);
}

pub(super) fn parse_app_path(path: &str) -> (Option<String>, Option<String>, Option<String>) {
    let (raw_path, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (path, None),
    };
    let key = raw_path
        .strip_prefix("/app/")
        .filter(|k| !k.is_empty() && !k.contains('/'))
        .map(str::to_string);
    let protocol = query_param(query, "protocol");
    let version = query_param(query, "version");
    (key, protocol, version)
}

pub(super) fn query_param(query: Option<&str>, name: &str) -> Option<String> {
    query.and_then(|q| {
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == name).then(|| v.to_string())
        })
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_resolved(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    resolved_rx: &std::sync::mpsc::Receiver<ResolvedApp>,
    env: &Arc<DispatchEnv>,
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
    use crate::protocol::error::PusherError;
    let mut wrote_any = false;
    while let Ok(ResolvedApp { token, gen, result }) = resolved_rx.try_recv() {
        let pe = {
            let Some(entry) = conns.get_mut(token) else {
                continue;
            };
            match &entry.pending_establish {
                Some(p) if p.gen == gen => {}
                _ => continue,
            }
            entry
                .pending_establish
                .take()
                .expect("pending_establish present")
        };

        let outcome = match result {
            Ok(crate::app::AppLookup::Found(app)) => {
                finish_establish(env, app, pe.codec, pe.notify, pe.mailbox_dropped)
            }
            Ok(crate::app::AppLookup::Disabled) => Err(Reject {
                error: PusherError::app_disabled(),
                codec: Some(pe.codec),
            }),
            Ok(crate::app::AppLookup::NotFound) => Err(Reject {
                error: PusherError::app_not_found(),
                codec: Some(pe.codec),
            }),
            Err(e) => {
                tracing::warn!(key = %pe.key, error = %e, "offloaded app lookup failed (transient)");
                Err(Reject {
                    error: PusherError::backend_unavailable(),
                    codec: Some(pe.codec),
                })
            }
        };

        match outcome {
            Ok(session) => {
                let action = {
                    let entry = &mut conns[token];
                    let established = ServerEvent::ConnectionEstablished {
                        socket_id: session.ctx.socket_id,
                        activity_timeout: env.activity_timeout,
                    };
                    let mut text = String::new();
                    session.codec.encode_into(&established, &mut text);
                    let mut out = BytesMut::new();
                    frame::encode_text(&mut out, text.as_bytes());
                    let _ = entry.conn.queue(out.freeze(), now_ns);
                    entry.session = Some(session);
                    flush_and_arm(poll, entry, now_ns)
                };
                fold_delta(conns, token, inflight_bytes, outbound_bytes);
                fold_codel(conns, token, codel_total);
                fold_drophead(conns, token, drophead_total);
                wrote_any = true;
                if action == Action::Close {
                    remove(
                        poll,
                        conns,
                        token,
                        local_subs,
                        wheel,
                        inflight_bytes,
                        outbound_bytes,
                        conn_counts,
                        app_registry,
                        node_conns,
                        cluster,
                    );
                } else {
                    wheel.touch(token, now_ns / 1_000_000);
                    arm_lifetime(wheel, env, token, now_ns / 1_000_000);
                    wheel.clear_handshake(token);
                }
            }
            Err(reject) => {
                {
                    let entry = &mut conns[token];
                    queue_reject(entry, &reject, now_ns);
                    let _ = flush_and_arm(poll, entry, now_ns);
                }
                fold_delta(conns, token, inflight_bytes, outbound_bytes);
                fold_codel(conns, token, codel_total);
                fold_drophead(conns, token, drophead_total);
                wrote_any = true;
                remove(
                    poll,
                    conns,
                    token,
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
    }
    wrote_any
}

pub(super) fn arm_handshake_interest(poll: &Poll, entry: &mut Entry, now_ns: u64) -> Action {
    let token = entry.token;
    if entry.conn.has_pending_writes() {
        return flush_and_arm(poll, entry, now_ns);
    }
    if entry.conn.writable_armed() {
        if poll
            .registry()
            .reregister(entry.conn.stream_mut(), token, Interest::READABLE)
            .is_err()
        {
            return Action::Close;
        }
        entry.conn.set_writable_armed(false);
    }
    Action::Keep
}
