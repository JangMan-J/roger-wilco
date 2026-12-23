//! Explicit, harness-free donor profile materialization for native cascade hosts.
//!
//! All flag names, subdirectory names, seed filenames, and registry contents come
//! from caller configuration. Nothing is copied from any ambient global profile,
//! and an absent registry materializes as an empty `mcpServers` map.

use serde_json::{Value, json};
use std::{
    fs, io,
    path::{Component, Path, PathBuf},
};

pub(super) const MCP_CONFIG_ENV: &str = "ROGER_CASCADE_MCP_CONFIG";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct ProfileSpec {
    pub(super) profile_dir: Option<PathBuf>,
    pub(super) profile_name: Option<String>,
    pub(super) profile_flag: Option<String>,
    pub(super) config_subdir: String,
    pub(super) state_subdir: String,
    pub(super) registry_file: String,
    pub(super) seed_from: Option<PathBuf>,
    pub(super) seed_files: Vec<String>,
    pub(super) mcp_config: Option<PathBuf>,
}

impl ProfileSpec {
    fn new() -> Self {
        Self {
            config_subdir: "config".into(),
            state_subdir: "state".into(),
            registry_file: "mcp_config.json".into(),
            ..Self::default()
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.profile_dir.is_some() || self.profile_name.is_some()
    }
}

#[derive(Debug)]
pub(super) struct ParsedArgs {
    pub(super) profile: ProfileSpec,
    /// Bound on the first-send MCP readiness gate; 0 disables it.
    pub(super) mcp_ready_wait_ms: u64,
    /// Bound on each donor bootstrap reply (initialize, session/new).
    pub(super) bootstrap_timeout_ms: u64,
    pub(super) program: String,
    pub(super) donor_args: Vec<String>,
}

pub(super) const DEFAULT_MCP_READY_WAIT_MS: u64 = 15_000;
pub(super) const DEFAULT_BOOTSTRAP_TIMEOUT_MS: u64 = 30_000;

/// Split `cascade` flags before `--` from the donor command and arguments after `--`.
pub(super) fn parse_args(args: &[String]) -> Result<ParsedArgs, String> {
    let mut profile = ProfileSpec::new();
    let mut mcp_ready_wait_ms = DEFAULT_MCP_READY_WAIT_MS;
    let mut bootstrap_timeout_ms = DEFAULT_BOOTSTRAP_TIMEOUT_MS;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if arg == "--" {
            let rest = &args[i + 1..];
            let Some((program, donor_args)) = rest.split_first() else {
                return Err("Expected cascade [OPTIONS] -- PROGRAM [ARG]...".into());
            };
            if program.is_empty() {
                return Err("Expected non-empty donor PROGRAM after --".into());
            }
            if profile.enabled() {
                if profile.profile_dir.is_some() && profile.profile_name.is_some() {
                    return Err("Use either --profile-dir or --profile-name, not both".into());
                }
                if profile
                    .profile_flag
                    .as_deref()
                    .is_none_or(|flag| flag.is_empty() || !flag.starts_with('-'))
                {
                    return Err(
                        "Profile management requires --profile-flag starting with '-'".into(),
                    );
                }
                validate_leaf("config-subdir", &profile.config_subdir)?;
                validate_leaf("state-subdir", &profile.state_subdir)?;
                validate_leaf("registry-file", &profile.registry_file)?;
                for name in &profile.seed_files {
                    validate_leaf("seed-file", name)?;
                }
                if let Some(name) = &profile.profile_name {
                    validate_leaf("profile-name", name)?;
                }
                if !profile.seed_files.is_empty() && profile.seed_from.is_none() {
                    return Err("--seed-file requires --seed-from".into());
                }
            }
            return Ok(ParsedArgs {
                profile,
                mcp_ready_wait_ms,
                bootstrap_timeout_ms,
                program: program.clone(),
                donor_args: donor_args.to_vec(),
            });
        }
        let next = |idx: usize, flag: &str| -> Result<String, String> {
            args.get(idx + 1)
                .cloned()
                .ok_or_else(|| format!("Missing value for {flag}"))
        };
        match arg {
            "--profile-dir" => profile.profile_dir = Some(PathBuf::from(next(i, arg)?)),
            "--profile-name" => profile.profile_name = Some(next(i, arg)?),
            "--profile-flag" => profile.profile_flag = Some(next(i, arg)?),
            "--config-subdir" => profile.config_subdir = next(i, arg)?,
            "--state-subdir" => profile.state_subdir = next(i, arg)?,
            "--registry-file" => profile.registry_file = next(i, arg)?,
            "--seed-from" => profile.seed_from = Some(expand_home(&next(i, arg)?)?),
            "--seed-file" => profile.seed_files.push(next(i, arg)?),
            "--mcp-config" => profile.mcp_config = Some(expand_home(&next(i, arg)?)?),
            "--bootstrap-timeout-ms" => {
                bootstrap_timeout_ms = next(i, arg)?.parse().map_err(|_| {
                    format!("--bootstrap-timeout-ms expects a non-negative integer, got {:?}", args.get(i + 1))
                })?;
            }
            "--mcp-ready-wait-ms" => {
                mcp_ready_wait_ms = next(i, arg)?.parse().map_err(|_| {
                    format!("--mcp-ready-wait-ms expects a non-negative integer, got {:?}", args.get(i + 1))
                })?;
            }
            other => return Err(format!("Unknown cascade option before '--': {other}")),
        }
        i += 2;
    }
    Err("Expected cascade [OPTIONS] -- PROGRAM [ARG]...".into())
}

fn expand_home(raw: &str) -> Result<PathBuf, String> {
    if let Some(rest) = raw.strip_prefix("~/") {
        let home = std::env::var_os("HOME")
            .filter(|h| !h.is_empty())
            .ok_or_else(|| format!("Cannot expand '{raw}': HOME is unset"))?;
        return Ok(PathBuf::from(home).join(rest));
    }
    Ok(PathBuf::from(raw))
}

fn validate_leaf(label: &str, value: &str) -> Result<(), String> {
    let mut comps = Path::new(value).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(s)), None) if !s.is_empty() && !value.contains('\\') => Ok(()),
        _ => Err(format!("--{label} must be a single path segment: {value}")),
    }
}

fn ensure_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn write_private_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    fs::write(&tmp, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))?;
    }
    fs::rename(&tmp, path)
}

fn check_no_plugins(config_dir: &Path) -> io::Result<()> {
    let plugins_dir = config_dir.join("plugins");
    if !plugins_dir.exists() {
        return Ok(());
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(&plugins_dir)? {
        let entry = entry?;
        found.push(entry.file_name().to_string_lossy().into_owned());
    }
    if !found.is_empty() {
        found.sort();
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "managed profile contains unapproved plugins in {}: {}",
                plugins_dir.display(),
                found.join(", ")
            ),
        ));
    }
    Ok(())
}

fn load_registry_bytes(source: Option<&Path>) -> io::Result<Vec<u8>> {
    let Some(path) = source else {
        return serde_json::to_vec_pretty(&json!({"mcpServers": {}}))
            .map_err(|e| io::Error::other(e.to_string()));
    };
    let raw = fs::read_to_string(path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("reading MCP registry {}: {e}", path.display()),
        )
    })?;
    let parsed: Value = serde_json::from_str(&raw).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid JSON in MCP registry {}: {e}", path.display()),
        )
    })?;
    if !parsed.get("mcpServers").is_some_and(Value::is_object) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "MCP registry {} must contain an object 'mcpServers' field",
                path.display()
            ),
        ));
    }
    let mut out = serde_json::to_vec_pretty(&parsed).map_err(|e| io::Error::other(e.to_string()))?;
    out.push(b'\n');
    Ok(out)
}

/// Server names the managed registry will declare, read from the same source
/// `prepare` materializes. Empty when no profile is managed or the registry is
/// empty, which leaves the first-send gate off.
pub(super) fn registry_names(spec: &ProfileSpec) -> io::Result<Vec<String>> {
    if !spec.enabled() {
        return Ok(Vec::new());
    }
    let env_mcp = std::env::var_os(MCP_CONFIG_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let source = spec.mcp_config.as_deref().or(env_mcp.as_deref());
    let parsed: Value = serde_json::from_slice(&load_registry_bytes(source)?)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(crate::cascade::readiness::expected_names(&parsed))
}

/// A client-declared server translated into the donor registry format.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Merge {
    /// Every server name the registry declares after the merge.
    pub(super) names: Vec<String>,
    /// Client entries not merged, with the reason.
    pub(super) skipped: Vec<(String, String)>,
}

/// The server environment as a registry map. ACP v1 and v2 both send it as a
/// list of `{name, value}` pairs; a map is accepted as a lenient extension.
/// A malformed or duplicated pair refuses the entry: launching a server with
/// a partial environment fails later, quietly.
fn env_map(env: &Value) -> Result<Option<Value>, String> {
    match env {
        Value::Object(map) if !map.is_empty() => Ok(Some(Value::Object(map.clone()))),
        Value::Object(_) => Ok(None),
        Value::Array(pairs) if pairs.is_empty() => Ok(None),
        Value::Array(pairs) => {
            let mut map = serde_json::Map::new();
            for pair in pairs {
                let (Some(key), Some(value)) = (
                    pair["name"].as_str().filter(|n| !n.is_empty()),
                    pair["value"].as_str(),
                ) else {
                    return Err(format!(
                        "env pair {:?} is missing a name or a string value",
                        pair
                    ));
                };
                if map.contains_key(key) {
                    return Err(format!("duplicate env name {key:?}"));
                }
                map.insert(key.to_owned(), json!(value));
            }
            Ok(Some(Value::Object(map)))
        }
        other => Err(format!("env must be a map or a list of pairs, got {other:?}")),
    }
}

/// Translate one ACP `mcpServers` entry into a donor registry entry keyed by
/// name. Stdio servers map to `command`/`args`/`env`; HTTP servers map to
/// `url`. Any non-empty headers (list or map), ACP-native servers and anything
/// carrying an OAuth hint are refused: the registry format for them is not established, and an OAuth
/// flow belongs behind the loan, not in a file the donor reads.
pub(super) fn translate(server: &Value) -> Result<(String, Value), String> {
    let Some(name) = server["name"].as_str().filter(|n| !n.is_empty()) else {
        return Err("missing server name".into());
    };
    let oauth = |map: &Value| {
        map.as_object().is_some_and(|o| {
            o.keys().any(|k| k.to_ascii_lowercase().contains("oauth"))
        })
    };
    if oauth(server) {
        return Err(format!("{name}: OAuth servers are not written to the donor registry"));
    }
    match server["type"].as_str() {
        Some("acp") => Err(format!("{name}: ACP-native servers are not donor-native")),
        Some("http") => {
            let Some(url) = server["url"].as_str().filter(|u| !u.is_empty()) else {
                return Err(format!("{name}: HTTP server without a url"));
            };
            // Any non-empty headers shape is refused: the registry has no
            // place for them, and a merged entry would silently lose them.
            let headers = &server["headers"];
            let carries_headers = match headers {
                Value::Null => false,
                Value::Array(h) => !h.is_empty(),
                Value::Object(h) => !h.is_empty(),
                _ => true,
            };
            if carries_headers {
                return Err(format!("{name}: HTTP headers cannot be expressed in the donor registry"));
            }
            Ok((name.to_owned(), json!({"url": url})))
        }
        Some("stdio") | None if server["command"].as_str().is_some_and(|c| !c.is_empty()) => {
            let mut entry = json!({"command": server["command"]});
            if let Some(args) = server["args"].as_array() {
                entry["args"] = json!(args);
            }
            if let Some(env) = env_map(&server["env"]).map_err(|e| format!("{name}: {e}"))? {
                entry["env"] = env;
            }
            Ok((name.to_owned(), entry))
        }
        Some(other) => Err(format!("{name}: unsupported server type {other:?}")),
        None => Err(format!("{name}: server without a command")),
    }
}

/// The managed registry file `prepare` materialized, for merging client
/// declarations into it before the donor reads it.
#[derive(Clone, Debug)]
pub(super) struct Registry {
    path: PathBuf,
}

impl Registry {
    pub(super) fn new(dir: &Path, spec: &ProfileSpec) -> Self {
        Self {
            path: dir.join(&spec.config_subdir).join(&spec.registry_file),
        }
    }

    fn load(&self) -> io::Result<Value> {
        serde_json::from_slice(&fs::read(&self.path)?)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }

    /// Merge client entries. A name the profile already declares is left as
    /// the profile wrote it and the client entry is skipped.
    pub(super) fn merge(&self, entries: Vec<(String, Value)>) -> io::Result<Merge> {
        let mut registry = self.load()?;
        let Some(servers) = registry["mcpServers"].as_object_mut() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "registry has no mcpServers object",
            ));
        };
        let mut skipped = Vec::new();
        for (name, entry) in entries {
            if servers.contains_key(&name) {
                skipped.push((name, "declared by the managed profile".to_owned()));
            } else {
                servers.insert(name, entry);
            }
        }
        let names = crate::cascade::readiness::expected_names(&registry);
        write_private_atomic(&self.path, &serde_json::to_vec_pretty(&registry)?)?;
        Ok(Merge { names, skipped })
    }
}

/// Resolve and materialize the managed profile directory, returning the `(flag, dir)` pair
/// to append to the donor command line.
pub(super) fn prepare(spec: &ProfileSpec) -> io::Result<Option<(String, PathBuf)>> {
    if !spec.enabled() {
        return Ok(None);
    }
    let dir = match (&spec.profile_dir, &spec.profile_name) {
        (Some(p), None) => p.clone(),
        (None, Some(name)) => crate::owner::state_dir()
            .map_err(io::Error::other)?
            .join("cascade")
            .join(name),
        _ => return Err(io::Error::other("ambiguous profile configuration")),
    };
    if !dir.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("profile directory must be absolute: {}", dir.display()),
        ));
    }
    let flag = spec
        .profile_flag
        .clone()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing --profile-flag"))?;

    let config_dir = dir.join(&spec.config_subdir);
    let state_dir = dir.join(&spec.state_subdir);
    ensure_private_dir(&dir)?;
    ensure_private_dir(&config_dir)?;
    ensure_private_dir(&state_dir)?;
    check_no_plugins(&config_dir)?;

    let env_mcp = std::env::var_os(MCP_CONFIG_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let source = spec.mcp_config.as_deref().or(env_mcp.as_deref());
    let registry_bytes = load_registry_bytes(source)?;
    write_private_atomic(&config_dir.join(&spec.registry_file), &registry_bytes)?;

    if let Some(seed_from) = &spec.seed_from {
        for name in &spec.seed_files {
            let dst = state_dir.join(name);
            if dst.exists() {
                continue;
            }
            let src = seed_from.join(name);
            if !src.is_file() {
                continue;
            }
            let bytes = fs::read(&src)?;
            write_private_atomic(&dst, &bytes)?;
        }
    }

    Ok(Some((flag, dir)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn strings(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parse_allows_plain_launch_without_profile() {
        let parsed = parse_args(&strings(&["--", "donor", "serve", "--flag"])).unwrap();
        assert!(!parsed.profile.enabled());
        assert_eq!(parsed.program, "donor");
        assert_eq!(parsed.donor_args, strings(&["serve", "--flag"]));
        assert_eq!(parsed.mcp_ready_wait_ms, DEFAULT_MCP_READY_WAIT_MS);
        assert_eq!(parsed.bootstrap_timeout_ms, DEFAULT_BOOTSTRAP_TIMEOUT_MS);
        assert!(registry_names(&parsed.profile).unwrap().is_empty());

        let parsed = parse_args(&strings(&[
            "--mcp-ready-wait-ms", "0", "--", "donor",
        ]))
        .unwrap();
        assert_eq!(parsed.mcp_ready_wait_ms, 0, "0 disables the first-send gate");
        let err = parse_args(&strings(&["--mcp-ready-wait-ms", "soon", "--", "donor"]))
            .unwrap_err();
        assert!(err.contains("--mcp-ready-wait-ms"), "{err}");
        let err = parse_args(&strings(&["--bootstrap-timeout-ms", "soon", "--", "donor"]))
            .unwrap_err();
        assert!(err.contains("--bootstrap-timeout-ms"), "{err}");
    }

    #[test]
    fn parse_rejects_missing_flag_and_traversal() {
        let err = parse_args(&strings(&["--profile-dir", "/tmp/p", "--", "donor"])).unwrap_err();
        assert!(err.contains("--profile-flag"));

        let err = parse_args(&strings(&[
            "--profile-dir",
            "/tmp/p",
            "--profile-flag",
            "--data-dir",
            "--seed-from",
            "/tmp/s",
            "--seed-file",
            "../secret",
            "--",
            "donor",
        ]))
        .unwrap_err();
        assert!(err.contains("seed-file"));

        let err = parse_args(&strings(&[
            "--profile-name",
            "a/b",
            "--profile-flag",
            "--data-dir",
            "--",
            "donor",
        ]))
        .unwrap_err();
        assert!(err.contains("profile-name"));
    }

    #[test]
    fn prepare_writes_empty_registry_and_seeds_missing_files_only() {
        let tmp = TempDir::new().unwrap();
        let profile = tmp.path().join("managed");
        let seed = tmp.path().join("seed");
        fs::create_dir_all(&seed).unwrap();
        fs::write(seed.join("tok"), "initial").unwrap();
        fs::write(seed.join("other"), "do-not-copy").unwrap();

        let spec = ProfileSpec {
            profile_dir: Some(profile.clone()),
            profile_flag: Some("--data-dir".into()),
            config_subdir: "config".into(),
            state_subdir: "state".into(),
            registry_file: "mcp_config.json".into(),
            seed_from: Some(seed.clone()),
            seed_files: vec!["tok".into()],
            ..ProfileSpec::default()
        };

        let (flag, dir) = prepare(&spec).unwrap().unwrap();
        assert_eq!(flag, "--data-dir");
        assert_eq!(dir, profile);

        let reg: Value =
            serde_json::from_str(&fs::read_to_string(profile.join("config/mcp_config.json")).unwrap())
                .unwrap();
        assert_eq!(reg, json!({"mcpServers": {}}));
        assert_eq!(
            fs::read_to_string(profile.join("state/tok")).unwrap(),
            "initial"
        );
        assert!(!profile.join("state/other").exists());

        // Simulate donor refreshing the token in place; re-prepare must keep it.
        fs::write(profile.join("state/tok"), "refreshed").unwrap();
        prepare(&spec).unwrap();
        assert_eq!(
            fs::read_to_string(profile.join("state/tok")).unwrap(),
            "refreshed"
        );
    }

    #[test]
    fn prepare_copies_explicit_registry_and_rejects_plugins() {
        let tmp = TempDir::new().unwrap();
        let profile = tmp.path().join("managed");
        let cfg = tmp.path().join("explicit.json");
        fs::write(
            &cfg,
            r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:9/mcp"}}}"#,
        )
        .unwrap();

        let spec = ProfileSpec {
            profile_dir: Some(profile.clone()),
            profile_flag: Some("--data-dir".into()),
            config_subdir: "config".into(),
            state_subdir: "state".into(),
            registry_file: "mcp_config.json".into(),
            mcp_config: Some(cfg),
            ..ProfileSpec::default()
        };
        prepare(&spec).unwrap();
        let reg: Value =
            serde_json::from_str(&fs::read_to_string(profile.join("config/mcp_config.json")).unwrap())
                .unwrap();
        assert_eq!(reg["mcpServers"]["docs"]["url"], "http://127.0.0.1:9/mcp");
        // The first-send gate waits on the registry keys the donor will report.
        assert_eq!(registry_names(&spec).unwrap(), ["docs"]);

        // Any plugin placed inside the managed profile must fail closed.
        fs::create_dir_all(profile.join("config/plugins/rogue")).unwrap();
        let err = prepare(&spec).unwrap_err();
        assert!(err.to_string().contains("rogue"));
    }

    #[test]
    fn translate_maps_stdio_and_http_and_refuses_the_rest() {
        assert_eq!(
            translate(&json!({"type": "stdio", "name": "docs", "command": "npx",
                              "args": ["-y", "docs"], "env": {"TOKEN": "x"}})).unwrap(),
            ("docs".into(), json!({"command": "npx", "args": ["-y", "docs"], "env": {"TOKEN": "x"}}))
        );
        // A declaration without a type and with a command is stdio; an empty
        // env is left out. The map form of env is the lenient extension.
        assert_eq!(
            translate(&json!({"name": "bare", "command": "run", "env": {}})).unwrap(),
            ("bare".into(), json!({"command": "run"}))
        );
        assert_eq!(
            translate(&json!({"type": "http", "name": "web", "url": "http://127.0.0.1:9/mcp"})).unwrap(),
            ("web".into(), json!({"url": "http://127.0.0.1:9/mcp"}))
        );
        for (server, reason) in [
            (json!({"type": "http", "name": "h", "url": "http://x", "headers": [{"name": "Authorization"}]}), "headers"),
            (json!({"type": "acp", "name": "a"}), "ACP-native"),
            (json!({"type": "stdio", "name": "o", "command": "c", "oauth": {"provider": "p"}}), "OAuth"),
            (json!({"type": "sse", "name": "s"}), "unsupported"),
            (json!({"type": "stdio", "command": "c"}), "missing server name"),
        ] {
            assert!(translate(&server).unwrap_err().contains(reason), "{server}");
        }
    }

    #[test]
    fn translate_refuses_every_non_empty_headers_shape() {
        let server = |headers: Value| json!({"type": "http", "name": "web",
            "url": "http://127.0.0.1:9/mcp", "headers": headers});
        // Absent, null and empty headers pass through.
        for headers in [Value::Null, json!([]), json!({})] {
            assert_eq!(
                translate(&server(headers)).unwrap(),
                ("web".into(), json!({"url": "http://127.0.0.1:9/mcp"}))
            );
        }
        // Any non-empty shape is refused rather than merged without its headers.
        for headers in [
            json!([{"name": "Authorization", "value": "Bearer x"}]),
            json!({"Authorization": "Bearer x"}),
            json!([{"name": "A"}]),
            json!({"A": null}),
        ] {
            let err = translate(&server(headers.clone())).unwrap_err();
            assert!(err.contains("headers"), "{headers}: {err}");
        }
    }

    #[test]
    fn translate_accepts_env_as_a_map_or_as_name_value_pairs() {
        // ACP v1 and v2 carry env as a list of {name, value}; a map is the
        // lenient extension.
        let pairs = json!({"type": "stdio", "name": "notes", "command": "notes",
                           "env": [{"name": "TOKEN", "value": "x"}, {"name": "N", "value": "1"}]});
        assert_eq!(
            translate(&pairs).unwrap(),
            ("notes".into(), json!({"command": "notes", "env": {"TOKEN": "x", "N": "1"}}))
        );
        assert_eq!(
            translate(&json!({"type": "stdio", "name": "m", "command": "c", "env": {"A": "1"}})).unwrap(),
            ("m".into(), json!({"command": "c", "env": {"A": "1"}}))
        );
        // A malformed or duplicated pair refuses the entry rather than
        // launching the server with a partial environment.
        for (env, reason) in [
            (json!([{"name": "A"}]), "missing a name or a string value"),
            (json!([{"value": "1"}]), "missing a name or a string value"),
            (json!([{"name": "A", "value": 1}]), "missing a name or a string value"),
            (json!([{"name": "A", "value": "1"}, {"name": "A", "value": "2"}]), "duplicate"),
        ] {
            let server = json!({"type": "stdio", "name": "notes", "command": "c", "env": env});
            assert!(translate(&server).unwrap_err().contains(reason), "{server}");
        }
    }

    #[test]
    fn merge_keeps_profile_entries_and_reports_skips() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("managed");
        let spec = ProfileSpec {
            profile_dir: Some(dir.clone()),
            profile_flag: Some("--data-dir".into()),
            ..ProfileSpec::new()
        };
        let declared = tmp.path().join("profile.json");
        fs::write(&declared, r#"{"mcpServers":{"docs":{"url":"http://127.0.0.1:9/mcp"}}}"#).unwrap();
        let spec = ProfileSpec { mcp_config: Some(declared), ..spec };
        prepare(&spec).unwrap();
        let registry = Registry::new(&dir, &spec);
        let merge = registry
            .merge(vec![
                ("docs".into(), json!({"command": "client-wins?"})),
                ("notes".into(), json!({"command": "notes", "args": ["serve"]})),
            ])
            .unwrap();
        assert_eq!(merge.names, ["docs", "notes"]);
        assert_eq!(merge.skipped, [("docs".to_owned(), "declared by the managed profile".to_owned())]);
        let after: Value =
            serde_json::from_str(&fs::read_to_string(dir.join("config/mcp_config.json")).unwrap()).unwrap();
        assert_eq!(after["mcpServers"]["docs"], json!({"url": "http://127.0.0.1:9/mcp"}));
        assert_eq!(after["mcpServers"]["notes"]["command"], "notes");
        assert_eq!(merge_names(&registry), ["docs", "notes"]);
        let perms = fs::metadata(dir.join("config/mcp_config.json")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(perms.permissions().mode() & 0o777, 0o600);
        }
    }

    fn merge_names(registry: &Registry) -> Vec<String> {
        crate::cascade::readiness::expected_names(&registry.load().unwrap())
    }

    #[test]
    fn prepare_rejects_malformed_registry() {
        let tmp = TempDir::new().unwrap();
        let profile = tmp.path().join("managed");
        let bad = tmp.path().join("bad.json");
        fs::write(&bad, r#"{"notServers":{}}"#).unwrap();

        let spec = ProfileSpec {
            profile_dir: Some(profile),
            profile_flag: Some("--data-dir".into()),
            config_subdir: "config".into(),
            state_subdir: "state".into(),
            registry_file: "mcp_config.json".into(),
            mcp_config: Some(bad),
            ..ProfileSpec::default()
        };
        let err = prepare(&spec).unwrap_err();
        assert!(err.to_string().contains("mcpServers"));
    }
}
