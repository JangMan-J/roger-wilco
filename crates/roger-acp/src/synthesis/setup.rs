//! Target-side setup extensions, independent of the session transport.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

/// Lower setup against the target's original `initialize` result, not the
/// synthesized capabilities sent to the client. Declarations stay intact for
/// downstream transport handling; explicit metadata slots take precedence.
/// Return unhandled append text for a start hook, not for native append peers.
pub(crate) fn lower_setup(
    negotiated: &Value,
    params: &mut Value,
    allow_subagents: bool,
) -> Option<String> {
    let params = params.as_object_mut()?;
    let legacy = negotiated["protocolVersion"] == 1
        || (negotiated.get("protocolVersion").is_none()
            && negotiated.get("agentCapabilities").is_some());
    let (caps, session) = if legacy {
        let caps = &negotiated["agentCapabilities"];
        (caps, &caps["sessionCapabilities"])
    } else {
        let caps = &negotiated["capabilities"];
        (caps, &caps["session"])
    };
    if !allow_subagents {
        restrict_subagents(caps, params);
    }
    let extensions = caps["_meta"].as_object();
    let eager = extensions
        .into_iter()
        .flatten()
        .filter(|(_, ext)| advertised(ext.get("eagerMcpServers")));
    let append = extensions
        .into_iter()
        .flatten()
        .filter(|(_, ext)| ext.pointer("/systemPrompt/append") == Some(&Value::Bool(true)));

    if eager.clone().next().is_some() {
        let mut seen = HashSet::new();
        let names: Vec<_> = params
            .get("mcpServers")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|s| s.get("name").and_then(Value::as_str))
            .filter(|name| !name.is_empty() && seen.insert(*name))
            .collect();
        if !names.is_empty() {
            let names = json!(names);
            if let Some(meta) = object_entry(params, "_meta") {
                for (ns, _) in eager {
                    if let Some(ext) = object_entry(meta, ns) {
                        ext.entry("eagerMcpServers")
                            .or_insert_with(|| names.clone());
                    }
                }
            }
        }
    }

    if advertised(session.get("systemPrompt")) || (!legacy && append.clone().next().is_none()) {
        return None;
    }
    let fallback = legacy && append.clone().next().is_none();
    let prompt = params
        .get("systemPrompt")
        .filter(|p| p["mode"] == "append")?;
    let text = prompt["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n\n");
    if !text.is_empty()
        && let Some(meta) = object_entry(params, "_meta")
    {
        // The unscoped v1 append slot is the existing compatibility fallback.
        let mut lowered = legacy && append_prompt(meta, &text);
        for (ns, _) in append {
            if let Some(ext) = object_entry(meta, ns) {
                lowered |= append_prompt(ext, &text);
            }
        }
        if lowered {
            params.remove("systemPrompt");
        }
    }
    if fallback && !text.is_empty() {
        params.remove("systemPrompt");
        return Some(text);
    }
    None
}

fn advertised(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::Bool(true) | Value::Object(_)))
}

/// Mirror each field advertised as true or an object in the original v1
/// agentCapabilities or v2 capabilities under `_meta.<namespace>`, directly
/// or inside `capabilitiesConfig` / `capabilities_config`. Write only that
/// exact path in setup: disable spawning, cap depth at one, deny all names.
/// A block alone or support for child reports grants no writable fields.
/// Override conflicting values, preserving unrelated keys and non-object slots.
pub(crate) fn restrict_subagents(caps: &Value, params: &mut Map<String, Value>) -> bool {
    let mut changed = false;
    for (ns, ext) in caps["_meta"].as_object().into_iter().flatten() {
        for block in [
            None,
            Some("capabilitiesConfig"),
            Some("capabilities_config"),
        ] {
            let offer = block.map_or(ext, |key| &ext[key]);
            let Some(fields) = offer.as_object() else {
                continue;
            };
            for (key, declaration) in fields {
                if !advertised(Some(declaration)) {
                    continue;
                }
                let restriction = match key.as_str() {
                    "enable_subagents" | "enableSubagents" => json!(false),
                    "max_subagent_depth" | "maxSubagentDepth" => json!(1),
                    "allowed_subagents" | "allowedSubagents" => json!([]),
                    _ => continue,
                };
                let Some(slot) = object_entry(params, "_meta").and_then(|m| object_entry(m, ns))
                else {
                    continue;
                };
                let slot = match block {
                    Some(name) => object_entry(slot, name),
                    None => Some(slot),
                };
                if let Some(slot) = slot {
                    slot.insert(key.clone(), restriction);
                    changed = true;
                }
            }
        }
    }
    changed
}

fn object_entry<'a>(
    map: &'a mut Map<String, Value>,
    key: &str,
) -> Option<&'a mut Map<String, Value>> {
    map.entry(key).or_insert_with(|| json!({})).as_object_mut()
}

fn append_prompt(meta: &mut Map<String, Value>, text: &str) -> bool {
    let Some(prompt) = object_entry(meta, "systemPrompt") else {
        return false;
    };
    prompt.entry("append").or_insert_with(|| json!(text));
    true
}
