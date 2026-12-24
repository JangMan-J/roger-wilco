//! Projections from donor reply shapes into ACPv2 results and updates.
//!
//! These are pure functions: a donor payload in, an ACPv2 shape out. Absent or
//! unrecognized data yields empty/neutral output rather than invented figures.

use serde_json::{Value, json};

/// A subscription usage block -> ACP quota pools. Absent or non-plan data
/// yields no pools rather than invented figures.
pub(super) fn quota(result: &Value) -> Value {
    let Some(used) = result["usedPercent"].as_f64() else {
        return json!({"pools": []});
    };
    let label = result["plan"].as_str().unwrap_or("Subscription");
    let mut meter =
        json!({"meterId": "usage", "label": label, "usedPercent": used, "unit": "percent"});
    if let Some(period) = result["period"].as_str().and_then(iso_duration) {
        meter["window"] = json!(period);
    }
    if let Some(ms) = result["resetsAtMs"].as_i64()
        && let Some(reset) = rfc3339(ms)
    {
        meter["resetsAt"] = json!(reset);
    }
    json!({"pools": [{"poolId": "plan", "label": label, "meters": [meter]}]})
}

/// A named billing period -> an ISO 8601 duration.
fn iso_duration(period: &str) -> Option<&'static str> {
    Some(match period {
        "hourly" => "PT1H",
        "daily" => "P1D",
        "weekly" => "P7D",
        "monthly" => "P30D",
        "yearly" | "annual" => "P365D",
        _ => return None,
    })
}

/// Epoch milliseconds -> RFC 3339 UTC, without a calendar dependency.
pub(crate) fn rfc3339(ms: i64) -> Option<String> {
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Civil-from-days (Howard Hinnant's algorithm), valid for the proleptic Gregorian calendar.
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    Some(format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z"))
}

/// A donor command list -> ACP available commands.
pub(super) fn commands(result: &Value) -> Value {
    let list: Vec<_> = result["commands"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let name = c["name"].as_str()?;
            let mut entry = json!({"name": name, "type": "command"});
            if let Some(desc) = c["description"].as_str() {
                entry["description"] = json!(desc);
            }
            if let Value::Object(input) = &c["input"] {
                let mut scope = input.clone();
                scope.entry("type".to_string()).or_insert(json!("text"));
                entry["input"] = Value::Object(scope);
            }
            Some(entry)
        })
        .collect();
    json!({"availableCommands": list})
}

/// A per-session usage block -> ACP work token counts.
pub(super) fn usage(result: &Value) -> Value {
    let u = &result["usage"];
    let n = |k: &str| u[k].as_u64().unwrap_or(0);
    json!({
        "inputTokens": n("inputTokens"),
        "outputTokens": n("outputTokens"),
        "totalTokens": n("totalTokens"),
        "cachedReadTokens": n("cachedReadTokens"),
        "cachedWriteTokens": n("cacheCreationTokens"),
        "thoughtTokens": n("reasoningTokens"),
    })
}

/// The per-request charge is the delta of cumulative session totals. `baseline`
/// holds the totals before this request.
pub fn usage_delta(baseline: &Value, usage: &Value) -> Value {
    let n = |v: &Value, k: &str| v[k].as_u64().unwrap_or(0);
    let d = |k: &str| n(usage, k).saturating_sub(n(baseline, k));
    json!({
        "inputTokens": d("inputTokens"),
        "outputTokens": d("outputTokens"),
        "totalTokens": d("totalTokens"),
        "cachedReadTokens": d("cachedReadTokens"),
        "cachedWriteTokens": d("cacheCreationTokens"),
        "thoughtTokens": d("reasoningTokens"),
    })
}

/// Session totals after a request whose own reply carried its counts.
pub(crate) fn usage_sum(baseline: &Value, counts: &Value) -> Value {
    let n = |v: &Value, k: &str| v[k].as_u64().unwrap_or(0);
    let mut sum = json!({});
    for (total, count) in [
        ("inputTokens", "inputTokens"),
        ("outputTokens", "outputTokens"),
        ("totalTokens", "totalTokens"),
        ("cachedReadTokens", "cachedReadTokens"),
        ("cacheCreationTokens", "cachedWriteTokens"),
        ("reasoningTokens", "thoughtTokens"),
    ] {
        sum[total] = json!(n(baseline, total).saturating_add(n(counts, count)));
    }
    sum
}

/// Normalize a donor auto-compaction phase update into an ACP `compaction_update`.
/// Returns `None` for updates that are not compaction phases.
pub fn compaction(update: &Value, compaction_id: &str) -> Option<Value> {
    let status = match update["sessionUpdate"].as_str()? {
        "auto_compact_started" => "in_progress",
        "auto_compact_completed" => "completed",
        _ => return None,
    };
    Some(json!({
        "sessionUpdate": "compaction_update",
        "status": status,
        "compactionId": compaction_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_maps_plan_usage() {
        let r = quota(
            &json!({"kind":"planUsage","plan":"Premium","period":"weekly","usedPercent":42.5,"resetsAtMs":1894060800000_i64}),
        );
        assert_eq!(r["pools"][0]["label"], json!("Premium"));
        assert_eq!(r["pools"][0]["meters"][0]["usedPercent"], json!(42.5));
        assert_eq!(r["pools"][0]["meters"][0]["window"], json!("P7D"));
        assert_eq!(
            r["pools"][0]["meters"][0]["resetsAt"],
            json!("2030-01-08T00:00:00Z")
        );
    }

    #[test]
    fn quota_absent_yields_no_pools() {
        assert_eq!(quota(&json!({})), json!({"pools":[]}));
        assert_eq!(quota(&json!({"kind":"other"})), json!({"pools":[]}));
    }

    #[test]
    fn commands_map_names_and_descriptions() {
        let r = commands(
            &json!({"commands":[{"name":"compact","description":"Compress","input":null},{"name":"memory"}]}),
        );
        let list = r["availableCommands"].as_array().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0]["name"], json!("compact"));
        assert_eq!(list[0]["description"], json!("Compress"));
        assert!(list[0].get("input").is_none());
        assert_eq!(list[1]["name"], json!("memory"));
    }

    #[test]
    fn usage_maps_token_counts() {
        let r = usage(
            &json!({"usage":{"inputTokens":10,"outputTokens":3,"totalTokens":13,"cachedReadTokens":2,"cacheCreationTokens":1,"reasoningTokens":4}}),
        );
        assert_eq!(r["inputTokens"], json!(10));
        assert_eq!(r["cachedWriteTokens"], json!(1));
        assert_eq!(r["thoughtTokens"], json!(4));
    }
}
