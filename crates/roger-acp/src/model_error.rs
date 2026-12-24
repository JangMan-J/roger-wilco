//! Present only the final refusal or failed work. The donor frame is already
//! recorded; do not turn warnings, retry notices or failed tools into failures.
use crate::{RawJsonRpcError, vendor::rfc3339};
use serde_json::{Value, json};

const AIR: &str = "/_meta/jetbrains/air/sessionFailure";
const QUOTA: i64 = -32003;
const AUTH: i64 = -32000;

/// This v1 server emits a complete warning as a step, then reports end_turn.
/// Do not interpret ordinary answer text or fragments that mention limits.
pub(super) fn quota_warning(agent: &str, update: &Value) -> Option<String> {
    if agent != "Antigravity ACP Server"
        || update["sessionUpdate"] != "agent_message_chunk"
        || !update["messageId"].as_str()?.starts_with("step-")
    {
        return None;
    }
    let text = update["content"]["text"]
        .as_str()?
        .strip_prefix("\n⚠ ")?
        .strip_suffix('\n')?;
    if (text.starts_with("Individual quota reached. ")
        || text.starts_with("5-hour third-party usage limit reached. "))
        && text.contains(" Resets in ")
        && !text.contains('\n')
    {
        return Some(text.to_owned());
    }
    None
}

/// With AIR, a v1 donor can return the terminal error on a successful receipt.
pub(super) fn air_completion(completion: &mut Value) {
    if completion["stopReason"] == "end_turn"
        && let Some(failure) = completion.pointer(AIR)
        && failure["severity"] == "error"
        && let Some(title) = failure["title"].as_str()
    {
        completion["error"] = json!({"code":-32603, "message":title});
        completion["stopReason"] = "error".into();
    }
}

pub(super) fn rejection(label: &str, error: &mut RawJsonRpcError) {
    let mut value = json!(error);
    project(label, &mut value, &Value::Null);
    if let Ok(projected) = serde_json::from_value(value) {
        *error = projected;
    }
}

pub(super) fn terminal(label: &str, state: &mut Value) {
    let air = state.pointer(AIR).cloned().unwrap_or_default();
    if let Some(error) = state.get_mut("error") {
        project(label, error, &air);
    }
}

// The HTTP status and body can both be part of a single message.
fn body(message: &str) -> Option<Value> {
    let message = message
        .strip_prefix("meta API error (429): ")
        .unwrap_or(message);
    let (prefix, rest) = message.split_at(message.find('{')?);
    if !prefix.is_empty() && prefix.trim_end_matches([' ', ':']).parse::<u16>().is_err() {
        return None;
    }
    let value: Value = serde_json::from_str(rest).ok()?;
    Some(value.get("error").cloned().unwrap_or(value))
}

fn sentence(message: &str) -> &str {
    let text = message.strip_prefix("Internal error: ").unwrap_or(message);
    if let Some((_, words)) = text.split_once("transport error (ResourceExhausted, HTTP 429): ") {
        return words
            .split_once(": RESOURCE_EXHAUSTED (code 429): ")
            .map_or(words, |(s, _)| s);
    }
    if text.starts_with("API error 429 [request_id=")
        && let Some((_, words)) = text.split_once("]: ")
    {
        return words.trim_end_matches(" (rate_limit_error)");
    }
    text.strip_prefix("error, status code: 429, message: ")
        .unwrap_or(text)
}

fn reset(data: &Value, air: &Value) -> Option<String> {
    data["resetsAt"]
        .as_str()
        .or_else(|| air["resetsAt"].as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            data["error"]["quota"]["resetsAtMs"]
                .as_i64()
                .and_then(rfc3339)
        })
        .or_else(|| {
            data["rateLimit"]["resetsAt"]
                .as_i64()?
                .checked_mul(1000)
                .and_then(rfc3339)
        })
}

// The Codex adapter presents a service error twice: a complete paragraph
// followed by the same message on the failed turn. Hold only that candidate,
// not the stream, and keep it unless the very next frame confirms the copy.
pub(super) fn echo_candidate(update: &Value) -> bool {
    update["sessionUpdate"] == "agent_message_chunk"
        && update["content"]["text"]
            .as_str()
            .and_then(|s| s.strip_suffix("\n\n"))
            .is_some_and(|s| {
                s.starts_with("You’ve hit your usage limit.")
                    || s.starts_with("You've hit your usage limit.")
                    || body(s).is_some_and(|v| v["message"].is_string())
            })
}

fn quota_sentence<'a>(data: &Value, text: &'a str) -> std::borrow::Cow<'a, str> {
    if let Some((limit, when)) = text.split_once(". Upgrade to Pro (")
        && matches!(
            limit,
            "You’ve hit your usage limit" | "You've hit your usage limit"
        )
        && let Some((_, time)) = when.rsplit_once(" or try again at ")
        && !time.is_empty()
    {
        return format!("{limit}. Try again at {time}").into();
    }
    let text = text
        .split_once(". Switch to another model, or manage usage credits at ")
        .filter(|(limit, _)| *limit == "You've hit your monthly spend limit")
        .map_or(
            text,
            |_| "You've hit your monthly spend limit. Switch to another model.",
        );
    let text = text
        .split_once(" To continue now, purchase extra usage or upgrade your plan: ")
        .map_or(text, |(limit, _)| limit);
    quota_scope(data, text).into()
}

fn quota_scope<'a>(data: &Value, text: &'a str) -> &'a str {
    match data["codexErrorInfo"].as_str() {
        Some("organizationSpendLimitExceeded") => {
            return "Your organization reached its spending limit.";
        }
        Some("projectSpendLimitExceeded") => return "Your project reached its spending limit.",
        Some("apiKeySpendLimitExceeded") => return "Your API key reached its spending limit.",
        _ => {}
    }
    if !matches!(
        text,
        "" | "Internal error" | "Quota exceeded" | "Rate limit exceeded" | "Codex turn failed."
    ) {
        return text;
    }
    match data["meterId"]
        .as_str()
        .or_else(|| data["rateLimit"]["rateLimitType"].as_str())
    {
        Some("five_hour") => "5-hour usage limit reached.",
        Some("seven_day") => match data["poolId"].as_str() {
            Some("seven_day_opus") => "Weekly Opus usage limit reached.",
            Some("seven_day_sonnet") => "Weekly Sonnet usage limit reached.",
            _ => "Weekly usage limit reached.",
        },
        Some("monthly_cap") => "Monthly spending limit reached.",
        Some("spend_cap") => "Spending limit reached.",
        Some("balance") => "No credits left.",
        _ if data["error"]["quota"]["limitKind"] == "tierLimit" => "Subscription quota exhausted.",
        _ => "Usage limit reached.",
    }
}

fn exhausted(data: &Value, provider: &Value, text: &str) -> bool {
    data["error"]["quota"].is_object()
        || data["sdkErrorCode"] == "USAGE_LIMIT_EXCEEDED"
        || data["class"] == "usage_limit"
        || (data["errorKind"] == "rate_limit" && data["rateLimit"]["status"] == "rejected")
        || matches!(
            data["codexErrorInfo"].as_str(),
            Some(
                "usageLimitExceeded"
                    | "organizationSpendLimitExceeded"
                    | "projectSpendLimitExceeded"
                    | "apiKeySpendLimitExceeded"
            )
        )
        || matches!(
            provider["type"].as_str(),
            Some("exceeded_current_quota_error" | "insufficient_quota")
        )
        || [
            "quota exceeded",
            "subscription quota exhausted",
            "5-hour usage limit reached",
            "your ai credits balance is too low",
            "you're out of usage credits",
            "your org is out of usage",
            "you've reached your free grok build usage limit",
            "you've hit your session limit",
            "you've hit your weekly limit",
            "you've hit your opus limit",
            "you've hit your sonnet limit",
            "you've hit your monthly spend limit",
            "you've hit your org's monthly spend limit",
            "quota exhausted",
            "individual quota reached",
            "5-hour third-party usage limit reached",
            "you've reached your 5-hour usage limit",
            "you've reached your weekly (7-day) usage limit",
            "you've reached your monthly usage limit",
            "you've hit your usage limit",
            "you've hit your individual spend limit",
            "your credit balance is insufficient",
            "your organization's extra usage balance has run out",
            "you've reached the extra usage limit set for your account",
        ]
        .iter()
        .any(|prefix| text.starts_with(prefix))
}

pub(super) fn project(label: &str, error: &mut Value, air: &Value) {
    let Some(code) = error["code"].as_i64() else {
        return;
    };
    let Some(raw) = error["message"].as_str() else {
        return;
    };
    let data = &error["data"];
    // Grok reports a provider refusal as "Invalid params". A real parameter
    // error has no provider failure and keeps the original diagnostic.
    let blocked = code == -32602
        && raw == "Invalid params"
        && data["failure"] == "openai"
        && data["message"]
            .as_str()
            .is_some_and(|s| s.starts_with("Request blocked: "));
    if matches!(code, -32800 | -32700 | -32602..=-32600 | -32002) && !blocked {
        return;
    }
    let air = data.pointer(AIR).unwrap_or(air);
    let title = air["title"].as_str().filter(|_| air["severity"] == "error");
    let message = title
        .or_else(|| {
            if blocked || matches!(raw, "Internal error" | "Internal error.") {
                data["error"]["message"]
                    .as_str()
                    .or_else(|| data["message"].as_str())
                    .or_else(|| data["details"].as_str())
            } else {
                None
            }
        })
        .unwrap_or(raw);
    let message = sentence(message);
    let provider = body(message).unwrap_or_default();
    let text = provider["message"].as_str().unwrap_or(message);
    let lower = text.to_ascii_lowercase().replace('’', "'");
    let info = &data["codexErrorInfo"];
    let mut new_code = code;
    let mut time = None;
    let limit;
    let words = if code == QUOTA || exhausted(data, &provider, &lower) {
        // A generic internal error invites an immediate prompt retry. Exhaustion
        // is a quota refusal, even when a donor wrapped it in HTTP 429.
        new_code = QUOTA;
        time = reset(data, air);
        limit = quota_sentence(data, text);
        limit.as_ref()
    } else if lower.contains("oauth session expired")
        || lower.starts_with("login expired")
        || lower.contains("authentication token has expired")
    {
        new_code = AUTH;
        "Your sign-in expired. Sign in again."
    } else if data["error"]["kind"] == "authRequired"
        || info == "unauthorized"
        || lower == "authentication required"
        || lower == "invalid authentication"
        || (code == AUTH && lower.starts_with("authentication required:"))
        || lower.starts_with("not logged in")
    {
        new_code = AUTH;
        "Sign in to continue."
    } else if lower.contains("alpn_failure") || info.get("httpConnectionFailed").is_some() {
        "Could not connect to the model service."
    } else if lower.starts_with("request timed out.")
        || lower.starts_with("no response headers within ")
    {
        "The model service did not respond in time."
    } else if lower == "antigravity stream ended without a finish reason" {
        "The response ended before the model finished."
    } else if lower.starts_with("websocket closed")
        || lower.starts_with("connection error.: econnreset:")
        || lower == "the agent stream ended without a result"
        || lower.starts_with("connection dropped")
        || matches!(
            lower.as_str(),
            "internal: conn closed" | "unexpected eof" | "bad connection"
        )
        || lower.starts_with("stream disconnected before completion")
        || [
            "responseStreamDisconnected",
            "responseStreamConnectionFailed",
            "responseTooManyFailedAttempts",
        ]
        .iter()
        .any(|k| info.get(k).is_some())
    {
        "The connection closed before the response finished."
    } else if lower.contains("self-signed certificate in certificate chain") {
        "The connection failed because the server certificate was not trusted."
    } else if lower.contains("server is temporarily limiting requests") {
        "The service is temporarily limiting requests. Try again later."
    } else if (info == "rateLimitExceeded"
        || data["errorKind"] == "rate_limit"
        || data["sdkErrorCode"] == "RATE_LIMIT_EXCEEDED")
        && text == "Internal error"
    {
        "Too many requests. Try again later."
    } else if text != raw
        || lower.contains("rate limit")
        || lower.starts_with("connection lost")
        || lower.starts_with("too many requests")
        || title.is_some()
    {
        text
    } else {
        return;
    };
    let mut plain = if label.is_empty() {
        words.to_owned()
    } else {
        format!("{label}: {words}")
    };
    if let Some(reset) = &time {
        if !plain.contains(reset) {
            if !plain.ends_with(['.', '!', '?']) {
                plain.push('.');
            }
            plain.push_str(&format!(" Resets at {reset}."));
        }
        if data.is_object() || data.is_null() {
            error["data"]["resetsAt"] = json!(reset);
        }
    }
    error["code"] = new_code.into();
    error["message"] = plain.into();
}
