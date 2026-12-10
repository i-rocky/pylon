use super::client::Scripts;
use super::keys::Keys;
use crate::webhook::event::WebhookEvent;
use crate::webhook::WebhookHandle;
use fred::clients::Pool;
use fred::interfaces::{HashesInterface, KeysInterface, LuaInterface, SetsInterface};
use fred::types::{Expiration, SetOptions};
use std::time::Duration;

pub(crate) struct SweepReport {
    pub acquired: bool,
    pub reaped: usize,
    pub vacated: Vec<(String, String)>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn sweep_once(
    pool: &Pool,
    scripts: &Scripts,
    keys: &Keys,
    node_id: &str,
    lease_ms: u64,
    sharded: bool,
    envelope_compat: bool,
    webhooks: &WebhookHandle,
    now: u64,
) -> SweepReport {
    if !acquire_lease(pool, keys, node_id, lease_ms).await {
        return SweepReport {
            acquired: false,
            reaped: 0,
            vacated: Vec::new(),
        };
    }

    let mut reaped = 0usize;
    let mut vacated: Vec<(String, String)> = Vec::new();

    let apps: Vec<String> = match pool.next().smembers(keys.apps()).await {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!(error = %e, "sweeper: SMEMBERS apps failed; skipping member reap this pass");
            Vec::new()
        }
    };

    for app in apps {
        let channels: Vec<String> = match pool.next().smembers(keys.chans(&app)).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, app, "sweeper: SMEMBERS chans failed; skipping app this pass");
                continue;
            }
        };

        for channel in channels {
            let occ = keys.occ(&app, &channel);
            let members: Vec<(String, String)> = match pool.next().hgetall(&occ).await {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(error = %e, app, channel, "sweeper: HGETALL occ failed; skipping channel");
                    continue;
                }
            };

            let stale: Vec<String> = members
                .iter()
                .filter_map(|(token, expire_at)| match expire_at.parse::<u64>() {
                    Ok(exp) if exp < now => Some(token.clone()),
                    Ok(_) => None,
                    Err(_) => {
                        tracing::warn!(app, channel, token, value = %expire_at, "sweeper: unparseable expireAt; treating as stale");
                        Some(token.clone())
                    }
                })
                .collect();

            if super::presence::is_presence(&channel) {
                for token in &stale {
                    super::presence::reap_member(
                        scripts,
                        pool,
                        keys,
                        &app,
                        &channel,
                        token,
                        sharded,
                        envelope_compat,
                        webhooks,
                    )
                    .await;
                }
            }

            if !stale.is_empty() {
                if let Err(e) = pool.next().hdel::<i64, _, _>(&occ, stale.clone()).await {
                    tracing::warn!(error = %e, app, channel, "sweeper: HDEL stale members failed; skipping channel");
                    continue;
                }
                reaped += stale.len();
            }

            let had_fresh_members = members.len() > stale.len();
            if had_fresh_members {
                continue;
            }

            let (won, drained): (i64, Vec<String>) = match scripts
                .vacate
                .evalsha_with_reload::<(i64, Vec<String>), _, _>(
                    pool.next(),
                    vec![
                        occ,
                        keys.chans(&app),
                        keys.presusers(&app, &channel),
                        keys.presinfo(&app, &channel),
                        keys.presmembers(&app, &channel),
                        keys.presseats(&app, &channel),
                    ],
                    vec![channel.clone()],
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error = %e, app, channel, "sweeper: VACATE cas failed; skipping channel");
                    continue;
                }
            };
            if won != 1 {
                continue;
            }

            super::presence::emit_drained_members(
                pool,
                keys,
                &app,
                &channel,
                &drained,
                sharded,
                envelope_compat,
                webhooks,
            )
            .await;
            webhooks.enqueue(WebhookEvent::ChannelVacated {
                app: app.clone(),
                channel: channel.clone(),
            });
            vacated.push((app.clone(), channel));
        }
    }

    let apps: Vec<String> = match pool.next().smembers(keys.apps()).await {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!(error = %e, "sweeper: SMEMBERS apps failed; skipping user reap this pass");
            Vec::new()
        }
    };
    for app in &apps {
        let users: Vec<String> = match pool.next().smembers(keys.users(app)).await {
            Ok(u) => u,
            Err(e) => {
                tracing::warn!(error = %e, app, "sweeper: SMEMBERS users failed");
                continue;
            }
        };
        for user_id in users {
            super::user::reap_user(
                scripts,
                pool,
                keys,
                app,
                &user_id,
                sharded,
                envelope_compat,
                now,
            )
            .await;
        }
    }

    // Prune dead nodes from the nodes set, reclaiming their per-app capacity counts
    // first. Order matters: once the id leaves `nodes`, nothing enumerates its hash
    // again (the hash's TTL backstop is then the only GC, and it removes the HASH,
    // not the cluster-total residue).
    let nodes: Vec<String> = match pool.next().smembers(keys.nodes()).await {
        Ok(n) => n,
        Err(e) => {
            tracing::warn!(error = %e, "sweeper: SMEMBERS nodes failed; skipping dead-node prune");
            Vec::new()
        }
    };
    for node in nodes {
        match pool.next().exists::<i64, _>(keys.node(&node)).await {
            Ok(0) => {
                let reclaimed = scripts
                    .reclaim_node
                    .evalsha_with_reload::<i64, _, _>(
                        pool.next(),
                        vec![keys.appconns(), keys.nodeconns(&node), keys.node(&node)],
                        Vec::<String>::new(),
                    )
                    .await;
                match reclaimed {
                    Ok(-1) => {
                        tracing::debug!(
                            node,
                            "sweeper: node re-advertised itself before the reclaim ran; leaving its capacity counts alone"
                        );
                        continue;
                    }
                    Ok(apps) => {
                        if apps > 0 {
                            tracing::debug!(
                                node,
                                apps,
                                "sweeper: reclaimed dead node's per-app capacity counts"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, node, "sweeper: dead-node capacity reclaim failed; keeping the nodes entry so the next sweep retries");
                        continue;
                    }
                }
                if let Err(e) = pool
                    .next()
                    .srem::<i64, _, _>(keys.nodes(), node.clone())
                    .await
                {
                    tracing::warn!(error = %e, node, "sweeper: SREM dead node failed");
                }
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, node, "sweeper: EXISTS node failed; skipping prune for this node");
            }
        }
    }

    SweepReport {
        acquired: true,
        reaped,
        vacated,
    }
}

async fn acquire_lease(pool: &Pool, keys: &Keys, node_id: &str, lease_ms: u64) -> bool {
    let lock = keys.sweeplock();
    let set: Result<Option<String>, _> = pool
        .next()
        .set(
            &lock,
            node_id,
            Some(Expiration::PX(lease_ms as i64)),
            Some(SetOptions::NX),
            false,
        )
        .await;
    match set {
        Ok(Some(_)) => return true, // "OK" → acquired
        Ok(None) => {}              // NX rejected → already held by someone
        Err(e) => {
            tracing::warn!(error = %e, "sweeper: SET sweeplock NX failed; yielding this pass");
            return false;
        }
    }

    const RENEW_LEASE_LUA: &str = r#"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
"#;
    let renewed: Result<i64, _> = pool
        .next()
        .eval(
            RENEW_LEASE_LUA,
            vec![lock],
            vec![node_id.to_string(), lease_ms.to_string()],
        )
        .await;
    match renewed {
        Ok(1) => true,
        Ok(_) => false, // owned by another node (or expired) → yield
        Err(e) => {
            tracing::warn!(error = %e, "sweeper: CAS lease renew failed; yielding this pass");
            false
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn sweeper_loop(
    pool: Pool,
    keys: Keys,
    node_id: String,
    lease_ms: u64,
    interval_secs: u64,
    sharded: bool,
    envelope_compat: bool,
    webhooks: WebhookHandle,
) {
    let scripts = Scripts::new();
    let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
    loop {
        ticker.tick().await;
        let report = sweep_once(
            &pool,
            &scripts,
            &keys,
            &node_id,
            lease_ms,
            sharded,
            envelope_compat,
            &webhooks,
            super::now_ms(),
        )
        .await;
        if report.acquired && (report.reaped > 0 || !report.vacated.is_empty()) {
            tracing::debug!(
                reaped = report.reaped,
                vacated = ?report.vacated,
                "redis sweeper pass complete"
            );
        } else {
            tracing::trace!(
                acquired = report.acquired,
                reaped = report.reaped,
                "redis sweeper pass complete"
            );
        }
    }
}
