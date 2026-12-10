use fred::clients::{Pool, SubscriberClient};
use fred::error::Error as FredError;
use fred::prelude::*;
use fred::types::scripts::Script;
use std::time::Duration;
use tokio::task::JoinHandle;

pub(crate) async fn publish_channel(
    pool: &Pool,
    channel: &str,
    payload: String,
    sharded: bool,
) -> Result<(), FredError> {
    if sharded {
        pool.next()
            .spublish::<(), _, _>(channel.to_string(), payload)
            .await
    } else {
        pool.next()
            .publish::<(), _, _>(channel.to_string(), payload)
            .await
    }
}

pub struct RedisClients {
    pub pool: Pool,
    pub sub: SubscriberClient,
    pub sub_manager: JoinHandle<()>,
}

impl RedisClients {
    pub async fn connect(redis_url: &str, pool_size: u32) -> anyhow::Result<RedisClients> {
        crate::transport::tls::install_crypto_provider();
        let config = Config::from_url(redis_url)?;
        let policy = ReconnectPolicy::new_exponential(0, 100, 30_000, 2);
        let conn_cfg = ConnectionConfig {
            connection_timeout: Duration::from_secs(10),
            ..Default::default()
        };
        let perf_cfg = PerformanceConfig {
            default_command_timeout: Duration::from_secs(10),
            ..Default::default()
        };

        let mut builder = Builder::from_config(config);
        builder.set_policy(policy);
        builder.set_connection_config(conn_cfg);
        builder.set_performance_config(perf_cfg);

        let pool = builder.build_pool(pool_size as usize)?;
        let sub = builder.build_subscriber_client()?;

        pool.init().await?;
        sub.init().await?;

        let sub_manager = tokio::spawn(resubscribe_on_reconnect(sub.clone()));

        Ok(RedisClients {
            pool,
            sub,
            sub_manager,
        })
    }
}

async fn resubscribe_on_reconnect(sub: SubscriberClient) {
    let mut reconnects = sub.reconnect_rx();
    loop {
        if let Err(tokio::sync::broadcast::error::RecvError::Closed) = reconnects.recv().await {
            return;
        }
        for channel in sub.tracked_channels() {
            log_resubscribe(sub.subscribe(channel.clone()).await, &channel);
        }
        for pattern in sub.tracked_patterns() {
            log_resubscribe(sub.psubscribe(pattern.clone()).await, &pattern);
        }
        for channel in sub.tracked_shard_channels() {
            log_resubscribe(sub.ssubscribe(channel.clone()).await, &channel);
        }
    }
}

fn log_resubscribe(result: Result<(), FredError>, channel: &str) {
    if let Err(e) = result {
        tracing::warn!(
            error = %e, channel,
            "failed to re-subscribe a Redis pub/sub channel after a reconnect"
        );
    }
}

const MEMBERSHIP_JOIN_LUA: &str = r#"
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('SADD', KEYS[2], ARGV[4])
return redis.call('HLEN', KEYS[1])
"#;

const UNSUBSCRIBE_LUA: &str = r#"
redis.call('HDEL', KEYS[1], ARGV[1])
local count = redis.call('HLEN', KEYS[1])
local won = 0
if count <= 0 then
  redis.call('DEL', KEYS[1])
  won = redis.call('SREM', KEYS[2], ARGV[2])
end
return {count, won}
"#;

const VACATE_LUA: &str = r#"
if redis.call('HLEN', KEYS[1]) ~= 0 then return {0, {}} end
local roster = redis.call('HKEYS', KEYS[3])
redis.call('DEL', KEYS[1])
if redis.call('SREM', KEYS[2], ARGV[1]) == 0 then return {0, {}} end
redis.call('DEL', KEYS[3], KEYS[4], KEYS[5], KEYS[6])
return {1, roster}
"#;

const RESEAT_LUA: &str = r#"
local function reseat(members, info, seats, user)
  local packed = redis.call('HGET', seats, user)
  if not packed then return end
  local live, seat = {}, nil
  for token, presented in string.gmatch(packed, '([^\n]*)\n([^\n]*)\n') do
    if redis.call('HEXISTS', members, token) == 1 then
      live[#live + 1] = token
      live[#live + 1] = presented
      seat = seat or presented
    end
  end
  if seat == nil then
    redis.call('HDEL', seats, user)
  else
    redis.call('HSET', seats, user, table.concat(live, '\n') .. '\n')
    redis.call('HSET', info, user, seat)
  end
end
"#;

const PRESENCE_JOIN_LUA: &str = r#"
local cap = tonumber(ARGV[4])
if cap >= 0
   and redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0
   and redis.call('HLEN', KEYS[1]) >= cap then
  return -1
end
redis.call('HSET', KEYS[3], ARGV[3], ARGV[1])
local seats = redis.call('HGET', KEYS[4], ARGV[1]) or ''
redis.call('HSET', KEYS[4], ARGV[1], seats .. ARGV[3] .. '\n' .. ARGV[2] .. '\n')
local conn = redis.call('HINCRBY', KEYS[1], ARGV[1], 1)
if conn == 1 then redis.call('HSET', KEYS[2], ARGV[1], ARGV[2]) end
return conn
"#;

const PRESENCE_LEAVE_LUA: &str = r#"
if redis.call('HDEL', KEYS[3], ARGV[2]) == 0 then
  return -1
end
local conn = redis.call('HINCRBY', KEYS[1], ARGV[1], -1)
if conn <= 0 then
  redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[4], ARGV[1])
else
  reseat(KEYS[3], KEYS[2], KEYS[4], ARGV[1])
end
return conn
"#;

const REAP_MEMBER_LUA: &str = r#"
local user_id = redis.call('HGET', KEYS[3], ARGV[1])
if not user_id then return {'', 0, 0} end
redis.call('HDEL', KEYS[3], ARGV[1])
local conn = tonumber(redis.call('HGET', KEYS[1], user_id) or '0') or 0
if conn <= 1 then
  local won = conn == 1 and 1 or 0
  redis.call('HDEL', KEYS[1], user_id)
  redis.call('HDEL', KEYS[2], user_id)
  redis.call('HDEL', KEYS[4], user_id)
  return {user_id, 0, won}
end
local left = redis.call('HINCRBY', KEYS[1], user_id, -1)
reseat(KEYS[3], KEYS[2], KEYS[4], user_id)
return {user_id, left, 0}
"#;

/// USER_REAP CAS script (the sweeper's stale-binding reap), the user twin of
/// [`REAP_MEMBER_LUA`]. HDELs every binding whose `expireAt` is in the past (an
/// unparseable stamp counts as stale — no live node can ever re-stamp it to a valid
/// future value) and, when that leaves the user with none, DELs the hash and
/// de-indexes them. `won == 1` iff THIS call's `SREM` removed the `users` entry: the
/// single cluster-wide `WatchOffline` emission right, so a concurrent signout that
/// already de-indexed the user leaves this reap silent.
///
/// Decision and writes are one script, so a signin landing anywhere near it is
/// serialised either wholly before (this call then sees a fresh binding and
/// declines) or wholly after (it re-establishes the user behind a reap that won).
/// Split across round trips, the decision could be made before the signin and the
/// `DEL` + `SREM` land after it — wiping a live binding, dropping an online user out
/// of `users(app)` for good, and publishing an offline for them.
///
/// Returns `{won, dead_node}` — `dead_node` is the first stale token's node prefix
/// (the publisher stamped on the `WatchOffline` so no live node self-dedups it), or
/// `''` when the hash had already TTL-lapsed while still indexed.
///
/// `KEYS[1]` = usr hash, `KEYS[2]` = users set.
/// `ARGV[1]` = now_ms, `ARGV[2]` = user_id.
const USER_REAP_LUA: &str = r#"
local now = tonumber(ARGV[1])
local bindings = redis.call('HGETALL', KEYS[1])
local dead_node = ''
local fresh = 0
for i = 1, #bindings, 2 do
  local expire_at = tonumber(bindings[i + 1])
  if expire_at ~= nil and expire_at >= now then
    fresh = fresh + 1
  else
    if dead_node == '' then
      local node = string.match(bindings[i], '^([^:]+):')
      if node then dead_node = node end
    end
    redis.call('HDEL', KEYS[1], bindings[i])
  end
end
if fresh > 0 then return {0, ''} end
redis.call('DEL', KEYS[1])
if redis.call('SREM', KEYS[2], ARGV[2]) == 0 then return {0, ''} end
return {1, dead_node}
"#;

const USER_SIGNOUT_LUA: &str = r#"
redis.call('HDEL', KEYS[1], ARGV[1])
local conn = redis.call('HLEN', KEYS[1])
local won = 0
if conn <= 0 then
  redis.call('DEL', KEYS[1])
  won = redis.call('SREM', KEYS[2], ARGV[2])
end
return {conn, won}
"#;

const ADMIT_APP_LUA: &str = r#"
local cap = tonumber(ARGV[2])
if cap ~= nil and cap > 0 then
  local cur = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0')
  if cur >= cap then return 0 end
end
redis.call('HINCRBY', KEYS[1], ARGV[1], 1)
redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
redis.call('EXPIRE', KEYS[2], ARGV[3])
return 1
"#;

const RELEASE_APP_LUA: &str = r#"
local node = redis.call('HINCRBY', KEYS[2], ARGV[1], -1)
if node < 0 then
  redis.call('HDEL', KEYS[2], ARGV[1])
  return 0
end
if node == 0 then redis.call('HDEL', KEYS[2], ARGV[1]) end
local total = redis.call('HINCRBY', KEYS[1], ARGV[1], -1)
if total <= 0 then redis.call('HDEL', KEYS[1], ARGV[1]) end
return total
"#;

const RECLAIM_NODE_LUA: &str = r#"
if redis.call('EXISTS', KEYS[3]) == 1 then return -1 end
local counts = redis.call('HGETALL', KEYS[2])
for i = 1, #counts, 2 do
  local app = counts[i]
  local n = tonumber(counts[i + 1]) or 0
  local total = tonumber(redis.call('HGET', KEYS[1], app) or '0')
  if total <= n then
    redis.call('HDEL', KEYS[1], app)
  else
    redis.call('HINCRBY', KEYS[1], app, -n)
  end
end
redis.call('DEL', KEYS[2])
return math.floor(#counts / 2)
"#;

const RESEED_NODE_CAPACITY_LUA: &str = r#"
for i = 4, #ARGV, 2 do
  redis.call('HSET', KEYS[2], ARGV[i], ARGV[i + 1])
end
redis.call('EXPIRE', KEYS[2], ARGV[3])
local nodes = redis.call('SMEMBERS', KEYS[3])
for i = 4, #ARGV, 2 do
  local total = tonumber(ARGV[i + 1])
  for _, node in ipairs(nodes) do
    if node ~= ARGV[2] then
      total = total + (tonumber(redis.call('HGET', ARGV[1] .. node, ARGV[i])) or 0)
    end
  end
  redis.call('HSET', KEYS[1], ARGV[i], total)
end
return math.floor((#ARGV - 3) / 2)
"#;

pub struct Scripts {
    pub membership_join: Script,
    pub unsubscribe: Script,
    pub vacate: Script,
    pub presence_join: Script,
    pub presence_leave: Script,
    pub reap_member: Script,
    pub user_reap: Script,
    pub user_signout: Script,
    pub admit_app: Script,
    pub release_app: Script,
    pub reclaim_node: Script,
    pub reseed_node_capacity: Script,
}

impl Scripts {
    pub fn new() -> Self {
        Self {
            membership_join: Script::from_lua(MEMBERSHIP_JOIN_LUA),
            unsubscribe: Script::from_lua(UNSUBSCRIBE_LUA),
            vacate: Script::from_lua(VACATE_LUA),
            presence_join: Script::from_lua(PRESENCE_JOIN_LUA),
            presence_leave: Script::from_lua(format!("{RESEAT_LUA}{PRESENCE_LEAVE_LUA}")),
            reap_member: Script::from_lua(format!("{RESEAT_LUA}{REAP_MEMBER_LUA}")),
            user_reap: Script::from_lua(USER_REAP_LUA),
            user_signout: Script::from_lua(USER_SIGNOUT_LUA),
            admit_app: Script::from_lua(ADMIT_APP_LUA),
            release_app: Script::from_lua(RELEASE_APP_LUA),
            reclaim_node: Script::from_lua(RECLAIM_NODE_LUA),
            reseed_node_capacity: Script::from_lua(RESEED_NODE_CAPACITY_LUA),
        }
    }
}

impl Default for Scripts {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripts_compile_including_presence() {
        let s = Scripts::new();
        assert_ne!(s.presence_join.sha1(), s.presence_leave.sha1());
        assert_ne!(s.membership_join.sha1(), s.presence_join.sha1());
        assert_ne!(s.reap_member.sha1(), s.presence_leave.sha1());
        assert_ne!(s.reap_member.sha1(), s.vacate.sha1());
    }

    /// `presseats` packs a seat as two newline-terminated lines, so neither half may
    /// contain one. A `member_token` is a UUID and a dotted integer pair; a `user_info`
    /// is whatever `serde_json` produced, which escapes every control character —
    /// including the newline a client can put inside a string.
    #[test]
    fn a_seat_never_contains_the_line_separator_it_is_packed_with() {
        let token = super::super::keys::member_token(
            &uuid::Uuid::new_v4().to_string(),
            crate::protocol::socket_id::SocketId::generate().as_str(),
        );
        assert!(!token.contains('\n'), "token was {token}");
        let info = serde_json::to_string(&serde_json::json!({"bio": "two\nlines"}))
            .expect("user_info must serialize");
        assert!(!info.contains('\n'), "user_info was {info}");
    }

    #[test]
    fn scripts_compile_including_user() {
        let s = Scripts::new();
        assert_ne!(s.membership_join.sha1(), s.user_signout.sha1());
        assert_ne!(s.user_signout.sha1(), s.unsubscribe.sha1());
        assert_ne!(s.user_reap.sha1(), s.user_signout.sha1());
        assert_ne!(s.user_reap.sha1(), s.reap_member.sha1());
    }

    #[test]
    fn scripts_compile_including_vacate() {
        let s = Scripts::new();
        assert_ne!(s.vacate.sha1(), s.unsubscribe.sha1());
        assert_ne!(s.vacate.sha1(), s.membership_join.sha1());
    }

    #[test]
    fn scripts_compile_including_app_capacity() {
        let s = Scripts::new();
        assert_ne!(s.admit_app.sha1(), s.release_app.sha1());
        assert_ne!(s.admit_app.sha1(), s.reclaim_node.sha1());
        assert_ne!(s.admit_app.sha1(), s.membership_join.sha1());
        assert_ne!(s.reseed_node_capacity.sha1(), s.reclaim_node.sha1());
    }
}
