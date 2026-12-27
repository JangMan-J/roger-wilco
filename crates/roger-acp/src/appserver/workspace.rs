//! Keep native workspace tools on loan-free sessions, not on loan or title threads.
use serde_json::{Map, Value, json};
use std::{io, time::Duration};
use tempfile::NamedTempFile;
use tokio::{process::Command, time::timeout};

pub(super) struct Catalogs {
    native: NamedTempFile,
    stripped: NamedTempFile,
}

fn save(models: &[Value]) -> io::Result<NamedTempFile> {
    let mut file = NamedTempFile::new()?;
    serde_json::to_writer(file.as_file_mut(), &json!({"models":models}))?;
    Ok(file)
}

pub(super) async fn catalog(program: &str) -> io::Result<Catalogs> {
    let output = timeout(
        Duration::from_secs(20),
        Command::new(program)
            .args(["debug", "models"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "debug models deadline"))??;
    if !output.status.success() {
        return Err(io::Error::other("debug models failed"));
    }
    let mut raw: Value = serde_json::from_slice(&output.stdout)?;
    if raw.is_array() {
        raw = json!({"models":raw});
    }
    let models = raw["models"]
        .as_array_mut()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| io::Error::other("expected a nonempty model catalog"))?;
    for row in models.iter_mut() {
        if !row["slug"].is_string() {
            return Err(io::Error::other("missing model slug"));
        }
        row["multi_agent_version"] = json!("disabled");
    }
    let native = save(models)?;
    for row in models.iter_mut() {
        row["apply_patch_tool_type"] = Value::Null;
        row["tool_mode"] = json!("direct");
        row["supports_search_tool"] = json!(false);
        if let Some(tools) = row["experimental_supported_tools"].as_array_mut() {
            tools.retain(|t| {
                !matches!(
                    t.as_str(),
                    Some("clock" | "send_message_to_user_async" | "send_user_message_async")
                )
            });
        }
    }
    Ok(Catalogs {
        native,
        stripped: save(models)?,
    })
}

pub(super) fn apply(config: &mut Map<String, Value>, catalogs: &Catalogs, strip: bool) {
    let catalog = if strip {
        &catalogs.stripped
    } else {
        &catalogs.native
    };
    config.insert("model_catalog_json".into(), json!(catalog.path()));
    if strip {
        config.insert("web_search".into(), json!("disabled"));
    }
    let flags = config.entry("features").or_insert_with(|| json!({}));
    flags["multi_agent"] = json!(false);
    flags["multi_agent_v2"] = json!(false);
    if !strip {
        return;
    }
    for flag in [
        "shell_tool",
        "view_image",
        "sleep_tool",
        "goals",
        "tool_suggest",
        "model_catalog_lookup",
    ] {
        flags[flag] = json!(false);
    }
}
