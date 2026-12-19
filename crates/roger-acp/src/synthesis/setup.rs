//! Target-side setup extensions, independent of the session transport.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

/// Lower setup against the target's original `initialize` result, not the
/// synthesized capabilities sent to the client. Declarations stay intact for
/// downstream transport handling; explicit metadata slots take precedence.
pub(crate) fn lower_setup(negotiated: &Value, params: &mut Value) {
    let Some(params) = params.as_object_mut() else {
        return;
    };
    let legacy =
        negotiated["protocolVersion"] == 1 || negotiated.get("agentCapabilities").is_some();
    let (caps, session) = if legacy {
        let caps = &negotiated["agentCapabilities"];
        (caps, &caps["sessionCapabilities"])
    } else {
        let caps = &negotiated["capabilities"];
        (caps, &caps["session"])
    };
    let extensions = caps["_meta"].as_object();
    let advertised =
        |value: Option<&Value>| matches!(value, Some(Value::Bool(true) | Value::Object(_)));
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
        return;
    }
    let Some(prompt) = params.get("systemPrompt").filter(|p| p["mode"] == "append") else {
        return;
    };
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
        // The unscoped ACP1 append slot is the existing compatibility fallback.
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
