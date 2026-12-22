//! Native usage facts translated to ACPv2 accounting and subscription quota.
//! Token counters are summed per active request from counted-once completions;
//! context occupancy and subscription windows stay separate projections.
use serde_json::{Value, json};

/// One reading of the native session running total.
#[derive(Default, Clone)]
struct Cum {
    input: i64,
    output: i64,
    total: i64,
    cache_read: i64,
    cache_write: i64,
}

impl Cum {
    /// Read a native `cumulative` object; missing fields count as zero.
    fn from(v: &Value) -> Self {
        let n = |k: &str| v[k].as_i64().unwrap_or(0);
        Self {
            input: n("promptTokens"),
            output: n("outputTokens"),
            total: n("totalTokens"),
            cache_read: n("cacheReadTokens"),
            cache_write: n("cacheWriteTokens"),
        }
    }
}

/// Per-request work counters.
///
/// Native `cumulative` is a session running total, so the charge for one
/// request is the delta from the baseline captured at admission. Reasoning
/// tokens are absent from `cumulative` and are summed across completions.
#[derive(Default)]
pub(super) struct Tokens {
    /// Running total when the request was admitted.
    baseline: Cum,
    /// Most recent running total reported by the host.
    latest: Cum,
    /// Reasoning tokens summed over the request's completions.
    thought: i64,
    /// Whether the request has produced any usage notification.
    seen: bool,
}

impl Tokens {
    /// Capture the running total at admission as this request's baseline.
    pub(super) fn start(&mut self) {
        self.baseline = self.latest.clone();
        self.thought = 0;
        self.seen = false;
    }

    /// Fold one native usage notification into the request's counters.
    pub(super) fn add(&mut self, p: &Value) {
        if p["cumulative"].is_object() {
            self.latest = Cum::from(&p["cumulative"]);
        }
        self.thought += p["usage"]["reasoningTokens"].as_i64().unwrap_or(0);
        self.seen = true;
    }

    /// The terminal `state_update.usage` work record the client charges once per receipt.
    pub(super) fn work(&self) -> Option<Value> {
        if !self.seen {
            return None;
        }
        let (b, l) = (&self.baseline, &self.latest);
        Some(json!({
            "inputTokens": l.input - b.input,
            "outputTokens": l.output - b.output,
            "totalTokens": l.total - b.total,
            "cachedReadTokens": l.cache_read - b.cache_read,
            "cachedWriteTokens": l.cache_write - b.cache_write,
            "thoughtTokens": self.thought,
        }))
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
    fn turn_charge_is_the_cumulative_delta() {
        let mut t = Tokens::default();
        assert!(t.work().is_none());
        t.start();
        t.add(&json!({"cumulative":{"promptTokens":100,"outputTokens":17,"totalTokens":117,"cacheReadTokens":15,"cacheWriteTokens":5},"usage":{"reasoningTokens":4}}));
        t.add(&json!({"cumulative":{"promptTokens":160,"outputTokens":30,"totalTokens":190,"cacheReadTokens":23,"cacheWriteTokens":5},"usage":{"reasoningTokens":2}}));
        let w = t.work().unwrap();
        assert_eq!(w["inputTokens"], json!(160));
        assert_eq!(w["outputTokens"], json!(30));
        assert_eq!(w["totalTokens"], json!(190));
        assert_eq!(w["cachedReadTokens"], json!(23));
        assert_eq!(w["thoughtTokens"], json!(6));
        // The next request charges only its own delta from the running total.
        t.start();
        assert!(t.work().is_none());
        t.add(&json!({"cumulative":{"promptTokens":169,"outputTokens":33,"totalTokens":202,"cacheReadTokens":23,"cacheWriteTokens":5},"usage":{"reasoningTokens":0}}));
        let w = t.work().unwrap();
        assert_eq!(w["inputTokens"], json!(9));
        assert_eq!(w["outputTokens"], json!(3));
        assert_eq!(w["totalTokens"], json!(12));
        assert_eq!(w["cachedReadTokens"], json!(0));
        assert_eq!(w["thoughtTokens"], json!(0));
    }

    #[test]
    fn context_projects_occupancy() {
        let u = context(&json!({"usedTokens":731,"windowTokens":8192})).unwrap();
        assert_eq!(u["used"], json!(731));
        assert_eq!(u["size"], json!(8192));
        assert!(context(&json!({"windowTokens":8192})).is_none());
    }
}
