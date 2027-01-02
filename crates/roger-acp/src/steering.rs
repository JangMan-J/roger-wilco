//! Same-turn insertions are addressed to the active prompt's receipt.
use serde_json::Value;

pub(crate) const STEERING: &str = "roger.sameTurnSteering";

pub(crate) const STEERING_VERSION: &str = "messageId/1";

/// The handshake advertises a version. A submission names the primary receipt
/// so a delayed instruction cannot be applied to a different turn.
pub(crate) fn steering_request(params: &Value) -> Result<Option<&str>, &'static str> {
    match &params["_meta"] {
        Value::Null => Ok(None),
        Value::Object(meta) => match meta.get(STEERING) {
            None => Ok(None),
            Some(Value::String(primary)) if !primary.trim().is_empty() => Ok(Some(primary)),
            _ => Err("Invalid same-turn steering marker"),
        },
        _ => Err("Invalid prompt metadata"),
    }
}

pub(crate) fn strip_steering_marker(params: &mut Value) {
    if params
        .get_mut("_meta")
        .and_then(Value::as_object_mut)
        .is_some_and(|meta| meta.remove(STEERING).is_some() && meta.is_empty())
    {
        params.as_object_mut().unwrap().remove("_meta");
    }
}
