use super::*;

pub(super) fn deindex_connection(session: &Session, local_subs: &mut LocalSubs) {
    let app: Arc<str> = Arc::from(session.ctx.app.id.as_str());
    let sid = &session.ctx.socket_id;
    // `difference` yields the baseline-only channels, so the chain enumerates
    // exactly the union — no duplicate keys, no temporary set allocation.
    let union = session
        .ctx
        .subscribed
        .iter()
        .chain(session.subs.difference(&session.ctx.subscribed));
    for channel in union {
        let k = (Arc::clone(&app), Arc::<str>::from(channel.as_str()));
        if let Some(subs) = local_subs.get_mut(&k) {
            if subs.remove(sid).is_some() {
                #[cfg(any(test, feature = "test-hooks"))]
                LOCAL_SUBS_SLOTS.fetch_sub(1, Ordering::Relaxed);
            }
            if subs.is_empty() {
                local_subs.remove(&k);
            }
        }
    }
}

pub(super) fn reconcile_membership(
    session: &mut Session,
    token: usize,
    local_subs: &mut LocalSubs,
) {
    if session.subs == session.ctx.subscribed {
        return;
    }
    let app: Arc<str> = Arc::from(session.ctx.app.id.as_str());
    let sid = &session.ctx.socket_id;
    let entry = (token, session.codec.version());

    let added: Vec<String> = session
        .ctx
        .subscribed
        .difference(&session.subs)
        .cloned()
        .collect();
    for channel in &added {
        let inserted = local_subs
            .entry((Arc::clone(&app), Arc::<str>::from(channel.as_str())))
            .or_default()
            .insert(*sid, entry)
            .is_none();
        if inserted {
            #[cfg(any(test, feature = "test-hooks"))]
            LOCAL_SUBS_SLOTS.fetch_add(1, Ordering::Relaxed);
        }
    }
    for channel in added {
        session.subs.insert(channel);
    }
    let live = &session.ctx.subscribed;
    session.subs.retain(|channel| {
        if live.contains(channel) {
            return true;
        }
        let k = (Arc::clone(&app), Arc::<str>::from(channel.as_str()));
        if let Some(subs) = local_subs.get_mut(&k) {
            if subs.remove(sid).is_some() {
                #[cfg(any(test, feature = "test-hooks"))]
                LOCAL_SUBS_SLOTS.fetch_sub(1, Ordering::Relaxed);
            }
            if subs.is_empty() {
                local_subs.remove(&k);
            }
        }
        false
    });
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum ShedBand {
    Normal,
    Pressure,
    Severe,
    Saturated,
}

pub(super) const BUDGET_PRESSURE_RELEASE_BAND: ShedBand = ShedBand::Normal;

pub(super) fn update_budget_pressure(bit: &AtomicBool, inflight: u64, budget: u64) {
    match shed_band(inflight, budget) {
        ShedBand::Saturated => bit.store(true, Ordering::Relaxed),
        BUDGET_PRESSURE_RELEASE_BAND => bit.store(false, Ordering::Relaxed),
        _ => {}
    }
}

pub(super) fn shed_band(inflight: u64, budget: u64) -> ShedBand {
    if budget == 0 {
        return ShedBand::Normal;
    }
    let scaled = inflight.saturating_mul(100);
    if scaled < budget.saturating_mul(80) {
        ShedBand::Normal
    } else if scaled < budget.saturating_mul(95) {
        ShedBand::Pressure
    } else if scaled < budget.saturating_mul(100) {
        ShedBand::Severe
    } else {
        ShedBand::Saturated
    }
}

pub(super) fn should_skip(band: ShedBand, out_bytes: usize, high_water: usize) -> bool {
    match band {
        ShedBand::Normal => false,
        ShedBand::Pressure => out_bytes * 2 > high_water, // > 50% full
        ShedBand::Severe => out_bytes * 16 > high_water,
        ShedBand::Saturated => true,
    }
}

#[doc(hidden)]
pub trait ConnIndex {
    fn open_conn(&mut self, token: usize) -> Option<&mut Connection>;
}

impl ConnIndex for slab::Slab<Entry> {
    fn open_conn(&mut self, token: usize) -> Option<&mut Connection> {
        let entry = self.get_mut(token)?;
        if entry.session.is_none() || entry.conn.state != ConnState::Open {
            return None;
        }
        Some(&mut entry.conn)
    }
}

#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn drain_broadcast_inbox<C: ConnIndex>(
    rx: &std::sync::mpsc::Receiver<crate::transport::fanout::BroadcastMsg>,
    local_subs: &LocalSubs,
    conns: &mut C,
    effective_budget: u64,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
    drophead_total: &mut u64,
    budget_saturated: Option<&AtomicBool>,
    now_ns: u64,
    touched: &mut HashSet<usize>,
    to_close: &HashSet<usize>,
) {
    while let Ok(msg) = rx.try_recv() {
        let crate::transport::fanout::BroadcastMsg {
            app,
            channel,
            frames,
            except,
        } = msg;
        let Some(subs) = local_subs.get(&(app, channel)) else {
            continue; // no local subscribers for this channel on this worker
        };
        let Some((_, first_frame)) = frames.first() else {
            continue; // nothing encoded for this message
        };
        let fast: Option<&Bytes> = (frames.len() == 1).then_some(first_frame);
        for (sid, &(token, version)) in subs.iter() {
            let band = shed_band(*inflight_bytes, effective_budget);
            if band == ShedBand::Saturated {
                if let Some(bit) = budget_saturated {
                    bit.store(true, Ordering::Relaxed);
                }
                continue;
            }
            if except.as_ref() == Some(sid) {
                continue; // sender exclusion
            }
            if to_close.contains(&token) {
                continue;
            }
            let Some(conn) = conns.open_conn(token) else {
                continue;
            };
            if should_skip(band, conn.out_bytes(), conn.high_water()) {
                continue;
            }
            let frame: &Bytes = match fast {
                Some(f) => f,
                None => frames
                    .iter()
                    .find(|(v, _)| *v == version)
                    .map(|(_, b)| b)
                    .unwrap_or(first_frame),
            };
            let _dropped = conn.queue(frame.clone(), now_ns);
            *inflight_bytes = inflight_bytes.wrapping_add(conn.take_inflight_delta() as u64);
            *outbound_bytes = outbound_bytes.wrapping_add(conn.take_outbound_delta() as u64);
            let dh = conn.take_drophead_dropped();
            if dh > 0 {
                *drophead_total = drophead_total.wrapping_add(dh);
            }
            touched.insert(token);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_broadcasts(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    rx: &std::sync::mpsc::Receiver<crate::transport::fanout::BroadcastMsg>,
    local_subs: &mut LocalSubs,
    wheel: &mut TimerWheel,
    effective_budget: u64,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
    codel_total: &mut u64,
    drophead_total: &mut u64,
    budget_saturated: Option<&AtomicBool>,
    now_ns: u64,
    conn_counts: &Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: &Arc<AppRegistry>,
    node_conns: &Arc<AtomicUsize>,
    cluster: &Option<crate::cluster::bridge::ClusterHandle>,
) -> bool {
    let mut touched: HashSet<usize> = HashSet::new();
    let mut to_close: HashSet<usize> = HashSet::new();

    drain_broadcast_inbox(
        rx,
        local_subs,
        conns,
        effective_budget,
        inflight_bytes,
        outbound_bytes,
        drophead_total,
        budget_saturated,
        now_ns,
        &mut touched,
        &to_close,
    );

    let wrote = !touched.is_empty();
    for token in touched {
        if to_close.contains(&token) {
            continue;
        }
        if let Some(entry) = conns.get_mut(token) {
            let action = flush_and_arm(poll, entry, now_ns);
            *inflight_bytes = inflight_bytes.wrapping_add(entry.conn.take_inflight_delta() as u64);
            *outbound_bytes = outbound_bytes.wrapping_add(entry.conn.take_outbound_delta() as u64);
            let cd = entry.conn.take_codel_dropped();
            if cd > 0 {
                *codel_total = codel_total.wrapping_add(cd);
            }
            let dh = entry.conn.take_drophead_dropped();
            if dh > 0 {
                *drophead_total = drophead_total.wrapping_add(dh);
            }
            if action == Action::Close {
                to_close.insert(token);
            }
        }
    }
    for token in to_close {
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
    wrote
}
