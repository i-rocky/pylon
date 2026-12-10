#[derive(Clone)]
pub struct Keys {
    prefix: String,
}

impl Keys {
    pub fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_owned(),
        }
    }

    pub fn msg(&self, app: &str, channel: &str) -> String {
        format!("{}:msg:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn occ(&self, app: &str, channel: &str) -> String {
        format!("{}:occ:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn cache(&self, app: &str, channel: &str) -> String {
        format!("{}:cache:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn chans(&self, app: &str) -> String {
        format!("{}:chans:{}", self.prefix, app)
    }

    pub fn node(&self, node_id: &str) -> String {
        format!("{}:node:{}", self.prefix, node_id)
    }

    pub fn nodes(&self) -> String {
        format!("{}:nodes", self.prefix)
    }

    /// Set key indexing every app that has ever had an occupied channel. The sweeper
    /// enumerates this set to find each app's `chans` index. Bounded by the configured
    /// apps, so it needs no cleanup.
    pub fn apps(&self) -> String {
        format!("{}:apps", self.prefix)
    }

    pub fn sweeplock(&self) -> String {
        format!("{}:sweeplock", self.prefix)
    }

    pub fn presusers(&self, app: &str, channel: &str) -> String {
        format!("{}:presusers:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn presinfo(&self, app: &str, channel: &str) -> String {
        format!("{}:presinfo:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn presmembers(&self, app: &str, channel: &str) -> String {
        format!("{}:presmembers:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn presseats(&self, app: &str, channel: &str) -> String {
        format!("{}:presseats:{}:{{{}}}", self.prefix, app, channel)
    }

    pub fn usr(&self, app: &str, user_id: &str) -> String {
        format!("{}:usr:{}:{{{}}}", self.prefix, app, user_id)
    }

    /// Per-app SET of users with >=1 cluster connection (sweeper enumerates this).
    pub fn users(&self, app: &str) -> String {
        format!("{}:users:{}", self.prefix, app)
    }

    pub fn usermsg(&self, app: &str, user_id: &str) -> String {
        format!("{}:usermsg:{}:{{{}}}", self.prefix, app, user_id)
    }

    pub fn watch(&self, app: &str, user_id: &str) -> String {
        format!("{}:watch:{}:{{{}}}", self.prefix, app, user_id)
    }

    pub fn appconns(&self) -> String {
        format!("{}:appconns", self.prefix)
    }

    pub fn nodeconns(&self, node_id: &str) -> String {
        format!("{}{}", self.nodeconns_prefix(), node_id)
    }

    pub fn nodeconns_prefix(&self) -> String {
        format!("{}:nodeconns:", self.prefix)
    }
}

pub fn member_token(node_id: &str, socket_id: &str) -> String {
    format!("{}:{}", node_id, socket_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn channel_keys_use_prefix_and_hash_tag() {
        let k = Keys::new("pylon");
        assert_eq!(k.msg("app1", "public-room"), "pylon:msg:app1:{public-room}");
        assert_eq!(k.occ("app1", "public-room"), "pylon:occ:app1:{public-room}");
        assert_eq!(k.cache("app1", "cache-x"), "pylon:cache:app1:{cache-x}");
        assert_eq!(k.chans("app1"), "pylon:chans:app1");
        assert_eq!(k.node("n1"), "pylon:node:n1");
        assert_eq!(k.nodes(), "pylon:nodes");
        assert_eq!(k.apps(), "pylon:apps");
        assert_eq!(k.sweeplock(), "pylon:sweeplock");
        assert_eq!(
            k.presusers("app1", "presence-room"),
            "pylon:presusers:app1:{presence-room}"
        );
        assert_eq!(
            k.presinfo("app1", "presence-room"),
            "pylon:presinfo:app1:{presence-room}"
        );
        assert_eq!(
            k.presmembers("app1", "presence-room"),
            "pylon:presmembers:app1:{presence-room}"
        );
        assert_eq!(
            k.presseats("app1", "presence-room"),
            "pylon:presseats:app1:{presence-room}"
        );
        assert_eq!(k.usr("app1", "u7"), "pylon:usr:app1:{u7}");
        assert_eq!(k.users("app1"), "pylon:users:app1");
        assert_eq!(k.usermsg("app1", "u7"), "pylon:usermsg:app1:{u7}");
        assert_eq!(k.watch("app1", "u7"), "pylon:watch:app1:{u7}");
        assert_eq!(k.appconns(), "pylon:appconns");
        assert_eq!(k.nodeconns("n1"), "pylon:nodeconns:n1");
    }
    #[test]
    fn member_token_is_node_and_socket() {
        assert_eq!(member_token("n1", "123.456"), "n1:123.456");
    }
}
