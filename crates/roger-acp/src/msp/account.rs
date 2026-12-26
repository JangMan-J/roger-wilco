//! Native credential state, usage facts and subscription quota.
//! Token counters are summed per active request from counted-once completions;
//! context occupancy and subscription windows stay separate projections.
use agent_client_protocol::v2::schema::{AuthState, SessionUpdate, TokenUsage, Usage};
use serde_json::{Value, json};

/// Both account/read and account/changed carry AccountState. The endpoint's
/// credentialRequired flag is independent of which credential is present.
pub(super) fn auth_state(account: &Value) -> AuthState {
    match account["state"].as_str() {
        Some("accountLogin" | "apiKey" | "envKey") => AuthState::Authenticated,
        // An endpoint without caller credentials can open a session signed out.
        Some("loggedOut") if account["credentialRequired"] == false => AuthState::NotRequired,
        Some("loggedOut") => AuthState::Unauthenticated,
        _ => AuthState::Unknown,
    }
}

/// Only completions for the active request enter this counter. The session-wide
/// `cumulative` also includes work done before resume or between prompts.
#[derive(Default)]
pub(super) struct Tokens {
    input: u64,
    output: u64,
    total: u64,
    cache_read: u64,
    cache_write: u64,
    thought: u64,
    seen: bool,
}

impl Tokens {
    pub(super) fn start(&mut self) {
        *self = Self::default();
    }

    /// MSP sends one event per completed model call. promptTokens already
    /// includes cached input, outputTokens includes reasoning. Do not convert a
    /// session total, replayed state or context gauge into another charge.
    pub(super) fn add(&mut self, p: &Value) -> Option<SessionUpdate> {
        let usage = &p["usage"];
        let (Some(input), Some(output), Some(total)) = (
            p["promptTokens"].as_u64(),
            usage["outputTokens"].as_u64(),
            p["totalTokens"].as_u64(),
        ) else {
            return None;
        };
        self.seen = true;
        self.input = self.input.saturating_add(input);
        self.output = self.output.saturating_add(output);
        self.total = self.total.saturating_add(total);
        self.cache_read = self
            .cache_read
            .saturating_add(usage["cacheReadTokens"].as_u64().unwrap_or(0));
        self.cache_write = self
            .cache_write
            .saturating_add(usage["cacheWriteTokens"].as_u64().unwrap_or(0));
        self.thought = self
            .thought
            .saturating_add(usage["reasoningTokens"].as_u64().unwrap_or(0));
        let mut counts = Usage::new(total);
        if input.checked_add(output) == Some(total) {
            counts = counts
                .input_tokens(input)
                .output_tokens(output)
                .cached_read_tokens(usage["cacheReadTokens"].as_u64())
                .cached_write_tokens(usage["cacheWriteTokens"].as_u64())
                .thought_tokens(usage["reasoningTokens"].as_u64().filter(|n| *n <= output));
        }
        Some(SessionUpdate::TokenUsage(
            TokenUsage::new(counts).model(p["modelId"].as_str().map(str::to_owned)),
        ))
    }

    pub(super) fn work(&self) -> Option<Value> {
        self.seen.then(|| {
            json!({
                "inputTokens": self.input,
                "outputTokens": self.output,
                "totalTokens": self.total,
                "cachedReadTokens": self.cache_read,
                "cachedWriteTokens": self.cache_write,
                "thoughtTokens": self.thought,
            })
        })
    }
}

/// `session/contextUsage` -> ACP `usage_update` occupancy (used / size).
pub(super) fn context(p: &Value) -> Option<Value> {
    let used = p["usedTokens"].as_i64()?;
    let mut body = json!({"sessionUpdate": "usage_update", "used": used});
    if let Some(size) = p["windowTokens"].as_i64() {
        body["size"] = json!(size);
    }
    Some(body)
}

/// `SubscriptionUsage` (usage/read result member or usage/changed params) ->
/// ACP `QuotaStatusResponse`. Absent windows yield no pools, never invented data.
pub(super) fn quota(usage: &Value) -> Value {
    let meter = |id: &str, label: &str, w: &Value| -> Value {
        let mut m = json!({"meterId": id, "label": label, "unit": "percent"});
        if let Some(p) = w["usedPercent"].as_i64() {
            m["usedPercent"] = json!(p);
        }
        m
    };
    // (native window field, ACP pool id, pool label, meter label)
    const WINDOWS: [(&str, &str, &str, &str); 2] = [
        ("window", "window", "Current window", "Window"),
        ("weekly", "weekly", "Weekly", "Weekly"),
    ];
    let pools: Vec<_> = WINDOWS
        .iter()
        .filter(|&(key, ..)| usage[key].is_object())
        .map(|&(key, pool, label, meter_label)| {
            json!({
                "poolId": pool,
                "label": label,
                "meters": [meter(pool, meter_label, &usage[key])],
            })
        })
        .collect();
    json!({"pools": pools})
}

/// Map a native reasoning tier to the client's thinking level; `None` for an
/// unknown tier.
pub(super) fn tier_to_level(tier: &str) -> Option<&'static str> {
    Some(match tier {
        "none" => "off",
        "minimal" => "minimal",
        "low" => "low",
        "medium" => "medium",
        "high" => "high",
        "xhigh" => "xhigh",
        "max" | "ultra" => "max",
        _ => return None,
    })
}

/// Map a client thinking level back to the native tier sent to the host;
/// `None` for an unknown level.
pub(super) fn level_to_tier(level: &str) -> Option<&'static str> {
    Some(match level {
        "off" => "none",
        "minimal" => "minimal",
        "low" => "low",
        "medium" => "medium",
        "high" => "high",
        "xhigh" => "xhigh",
        "max" => "max",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_windows_yield_no_pools() {
        assert_eq!(quota(&json!({})), json!({"pools":[]}));
        assert_eq!(
            quota(&json!({"tier":"x"}))["pools"]
                .as_array()
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn windows_map_to_used_percent_meters() {
        let q = quota(&json!({
            "window":{"usedPercent":27,"resetsAtMs":1,"windowDurationMins":300},
            "weekly":{"usedPercent":100,"resetsAtMs":2},
        }));
        let pools = q["pools"].as_array().unwrap();
        assert_eq!(pools.len(), 2);
        assert_eq!(pools[0]["meters"][0]["usedPercent"], json!(27));
        assert_eq!(pools[1]["meters"][0]["usedPercent"], json!(100));
    }

    #[test]
    fn effort_vocabularies_round_trip() {
        assert_eq!(tier_to_level("none"), Some("off"));
        assert_eq!(tier_to_level("ultra"), Some("max"));
        assert_eq!(tier_to_level("bogus"), None);
        assert_eq!(level_to_tier("off"), Some("none"));
        assert_eq!(level_to_tier("max"), Some("max"));
        assert_eq!(level_to_tier("ultra"), None);
    }

    #[test]
    fn context_projects_occupancy() {
        let u = context(&json!({"usedTokens":731,"windowTokens":8192})).unwrap();
        assert_eq!(u["used"], json!(731));
        assert_eq!(u["size"], json!(8192));
        assert!(context(&json!({"windowTokens":8192})).is_none());
    }
}
