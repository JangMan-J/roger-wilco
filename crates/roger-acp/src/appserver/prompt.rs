//! Validate the full prompt before doing any work with it.
use super::skills::Skills;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

pub(super) struct Input {
    pub blocks: Vec<Value>,
    pub compact: bool,
}

pub(super) fn lower(prompt: &Value, skills: &Skills) -> Result<Input, &'static str> {
    let blocks = prompt
        .as_array()
        .filter(|list| !list.is_empty())
        .ok_or("Expected a prompt")?;
    let mut compact = false;
    if let Some(line) = (blocks[0]["type"] == "text")
        .then(|| blocks[0]["text"].as_str())
        .flatten()
        && line.split_whitespace().next() == Some("/compact")
    {
        if line.trim() != "/compact" || blocks.len() != 1 {
            return Err("Compaction takes no instructions or extra blocks");
        }
        compact = true;
    }
    let blocks = blocks
        .iter()
        .enumerate()
        .map(|(i, block)| match block["type"].as_str() {
            Some("text") => block["text"].as_str().map(text).ok_or("Expected text"),
            Some("image") => image(block),
            Some("resource_link") => uri(block).map(text),
            Some("resource") => resource(&block["resource"]),
            Some("skill") if i == 0 => {
                let name = block["name"].as_str().ok_or("Expected a skill name")?;
                let path = skills
                    .path(name)
                    .ok_or("Skill not offered in this session")?;
                Ok(json!({"type":"skill","name":name,"path":path}))
            }
            Some("skill") => Err("A skill is allowed only as the first block"),
            _ => Err("Unsupported prompt content"),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Input { blocks, compact })
}

fn text(text: &str) -> Value {
    json!({"type":"text","text":text})
}

fn uri(value: &Value) -> Result<&str, &'static str> {
    value["uri"]
        .as_str()
        .filter(|uri| !uri.trim().is_empty())
        .ok_or("Expected a resource URI")
}

fn image(block: &Value) -> Result<Value, &'static str> {
    let mime = block["mimeType"]
        .as_str()
        .ok_or("Expected an image MIME type")?
        .to_ascii_lowercase();
    if !matches!(
        mime.as_str(),
        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
    ) {
        return Err("Unsupported image MIME type");
    }
    let data = block["data"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Expected inline image data")?;
    STANDARD.decode(data).map_err(|_| "Invalid image base64")?;
    Ok(json!({"type":"image","url":format!("data:{mime};base64,{data}")}))
}

fn resource(value: &Value) -> Result<Value, &'static str> {
    uri(value)?;
    let mime = match &value["mimeType"] {
        Value::Null => "",
        Value::String(mime) => mime.as_str(),
        _ => return Err("Invalid resource MIME type"),
    };
    let mime = mime.to_ascii_lowercase();
    let mut parts = mime.split(';');
    let kind = parts.next().unwrap_or_default().trim();
    if kind == "application/pdf" {
        return Err("PDF resources are unsupported");
    }
    match (&value["text"], &value["blob"]) {
        (Value::String(body), Value::Null) => Ok(text(body)),
        (Value::Null, Value::String(blob)) => {
            let charset = parts
                .filter_map(|field| field.trim().split_once('='))
                .find(|(key, _)| key.trim() == "charset")
                .map(|(_, v)| v.trim().trim_matches('"'));
            let utf8 = charset.is_none_or(|v| matches!(v, "utf-8" | "utf8"));
            let textual = kind.starts_with("text/")
                || matches!(
                    kind,
                    "application/json"
                        | "application/xml"
                        | "application/javascript"
                        | "application/yaml"
                        | "application/toml"
                )
                || kind.ends_with("+json")
                || kind.ends_with("+xml");
            if !utf8 || !textual {
                return Err("Unsupported binary resource");
            }
            let bytes = STANDARD
                .decode(blob)
                .map_err(|_| "Invalid resource base64")?;
            let body = std::str::from_utf8(&bytes).map_err(|_| "Resource is not UTF-8")?;
            Ok(text(body))
        }
        _ => Err("Expected exactly one resource body"),
    }
}
