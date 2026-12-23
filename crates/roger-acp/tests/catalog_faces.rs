use roger_acp::catalog::{ListOptions, list_catalog, list_with_synthesis, parse_key, resolve_open};
use serde_json::json;

#[tokio::test]
async fn normalized_listing_preserves_filters_and_native_target_ownership() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("targets.json");
    let local = |id: &str, version, model: &str| {
        json!({
            "id":id, "harness_label":id, "acp_version":version, "transport":"local",
            "command":["not-launched"], "exclude_models":["hidden"],
            "models":[{"id":model,"name":"Model"},{"id":model,"name":"Duplicate"},{"id":"","name":"Empty"},{"id":"hidden","name":"Hidden"}]
        })
    };
    std::fs::write(
        &config,
        json!({"targets":[
            local("worker",1,"family/a"),
            local("both",1,"old"),
            local("both",2,"native"),
            local("empty",1,"fallback"),
            local("empty",2,"hidden"),
            {"id":"remote","harness_label":"Remote","acp_version":1,"transport":"remote",
            "peer":"local","models":[{"id":"a","name":"Remote"}]}
        ]})
        .to_string(),
    )
    .unwrap();
    let options = ListOptions {
        config_path: Some(config),
        no_probe: true,
        cache_path: Some(tmp.path().join("cache")),
        ..Default::default()
    };
    let native = list_catalog(&options).await.unwrap();
    let faces = list_with_synthesis(&options).await.unwrap();
    assert_eq!(faces, native);
    assert_eq!(
        faces
            .models
            .iter()
            .map(|row| (row.key.as_str(), row.acp_version))
            .collect::<Vec<_>>(),
        [("worker/family/a", 1), ("both/native", 2), ("remote/a", 1)]
    );
    assert_eq!(faces.models[0].display_name, "Model");
}

#[test]
fn acpx_and_bare_routes_preserve_model_suffix_and_prefer_native_v2() {
    let peer = Peer::new("session");
    let config = peer.options.config_path.as_deref();
    let keys = ["local/family/a", "acpx/local/family/a"];
    for key in keys {
        let plan = resolve_open(key, config).unwrap();
        assert_eq!(plan.target.acp_version, 1);
        assert_eq!(plan.model_id, "family/a");
    }
    peer.configure(|c| {
        let mut native = c["targets"][0].clone();
        native["acp_version"] = json!(2);
        c["targets"].as_array_mut().unwrap().push(native);
    });
    for key in keys {
        let plan = resolve_open(key, config).unwrap();
        assert_eq!(plan.target.id, "local");
        assert_eq!(plan.model_id, "family/a");
        assert_eq!(plan.target.acp_version, 2);
    }
    assert_eq!(peer.launches(), 0);
}

#[tokio::test]
async fn target_ids_cannot_shadow_active_or_retired_prefixes() {
    let peer = Peer::new("session");
    for id in ["acp1", "acp2", "ACP1", "Acp2", "acpx", "AcPX"] {
        peer.configure(|c| c["targets"][0]["id"] = json!(id));
        let err = list_catalog(&peer.options).await.unwrap_err();
        assert!(err.contains(id), "{err}");
    }
    assert_eq!(peer.launches(), 0);
}

#[test]
fn retired_prefixes_cannot_select_a_target_or_become_target_ids() {
    let peer = Peer::new("session");
    for key in [
        "acp1/local/family/a",
        "acp2/local/family/a",
        "ACP1/local/m",
        "acpx/acp2/m",
        "acpx/acpx/m",
    ] {
        assert!(parse_key(key).is_err(), "{key}");
        assert!(
            resolve_open(key, peer.options.config_path.as_deref()).is_err(),
            "{key}"
        );
    }
    assert_eq!(peer.launches(), 0);
}

#[test]
fn picker_keys_require_a_target_and_model() {
    for key in [
        "",
        "/",
        "/m",
        "local",
        "local/",
        "acp1//m",
        "acp2/local",
        "acp2/local/",
        "acpx/",
        "acpx/local",
        "acpx/local/",
        "acpx//m",
    ] {
        assert!(parse_key(key).is_err(), "{key:?}");
    }
}

#[tokio::test]
async fn native_twin_alone_probes_and_populates_the_shared_cache() {
    let mut peer = Peer::new("session");
    peer.configure(|c| {
        let mut native = c["targets"][0].clone();
        native["acp_version"] = json!(2);
        native["env"]["PEER_MODELS"] = json!("native");
        c["targets"].as_array_mut().unwrap().insert(0, native);
    });
    assert_eq!(peer.models().await, ["local/new"]);
    assert_eq!(peer.launches(), 1);
    peer.options.no_probe = true;
    assert_eq!(peer.models().await, ["local/new"]);
    assert_eq!(peer.launches(), 1);
}

/// Record offers separately from launches: a successful downgrade needs
/// neither a fresh process nor a second handshake.
const PEER: &str = r#"#!/usr/bin/env python3
import json, os, sys
with open(os.environ["PEER_LAUNCHES"], "a") as log:
    log.write("launch\n")
mode = os.environ["PEER_MODELS"]
if mode == "mode-only" and os.path.exists(os.environ["PEER_LAUNCHES"] + ".next"):
    with open(os.environ["PEER_LAUNCHES"] + ".next") as f:
        mode = f.read()
if mode == "silent":
    import time
    time.sleep(12)
    sys.exit(0)
models = [{"modelId": "m-1", "name": "One"}, {"modelId": "m-2", "name": "Two"}]
for line in sys.stdin:
    msg = json.loads(line)
    if "id" not in msg:
        continue
    if msg["method"] == "initialize":
        version = msg["params"]["protocolVersion"]
        with open(os.environ["PEER_LAUNCHES"] + ".offers", "a") as log:
            print(version, file=log)
        if mode == "strict":
            if "clientInfo" in msg["params"] or "clientCapabilities" in msg["params"]:
                print(json.dumps({"jsonrpc":"2.0","id":msg["id"],
                                  "error":{"code":-32602,"message":"invalid params"}}), flush=True)
                break
            mode = "native"
        if version == 2 and mode.startswith("-"):
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],
                              "error":{"code":int(mode),"message":"rejected"}}), flush=True)
            break
        result = {"protocolVersion": 1, "agentCapabilities": {}}
        if mode == "stall-mcp":
            result["agentCapabilities"]["mcpCapabilities"] = {"http": True}
        if mode in ("native", "sparse", "mode-only-v2") and version == 2:
            result = {"protocolVersion":2,"capabilities":{"session":{}} if mode == "native" else {}}
        if mode == "init":
            result["_meta"] = {"modelState": {"currentModelId": "m-1", "availableModels": models}}
    elif msg["method"] == "session/new":
        if mode == "stall-mcp" and msg["params"]["mcpServers"]:
            import time
            with open(os.environ["PEER_LAUNCHES"] + ".mcp", "w") as log:
                log.write(msg["params"]["mcpServers"][0]["type"])
            time.sleep(10)
        result = {"sessionId": "s"}
        if mode == "setup-error":
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],
                              "error":{"code":-32000,"message":"setup failed"}}), flush=True)
            continue
        if mode in ("mode-only", "mode-only-v2", "empty-models"):
            key = "configId" if mode == "mode-only-v2" else "id"
            result["configOptions"] = [{key:"mode", "type":"select", "currentValue":"ask",
                                        "options":[{"value":"ask","name":"Ask"}]}]
            if mode == "empty-models":
                result["configOptions"].append({key:"model", "type":"select", "options":[]})
        elif mode in ("native", "sparse"):
            result["configOptions"] = [{"configId":"model","type":"select","currentValue":"new",
                                        "options":[{"value":"new","name":"New"}]}]
        elif mode != "init":
            result["configOptions"] = [{"id": "model", "type": "select", "currentValue": "m-1",
                "options": [{"value": m["modelId"], "name": m["name"]} for m in models]}]
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;

struct Peer {
    dir: tempfile::TempDir,
    options: ListOptions,
}

impl Peer {
    fn new(models: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("peer");
        std::fs::write(&program, PEER).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let config = dir.path().join("targets.json");
        std::fs::write(
            &config,
            json!({"targets":[{
                "id":"local", "harness_label":"Local", "acp_version":1, "transport":"local",
                "command":[program],
                "env":{"PEER_LAUNCHES": dir.path().join("launches"), "PEER_MODELS": models}
            }]})
            .to_string(),
        )
        .unwrap();
        let options = ListOptions {
            config_path: Some(config),
            cache_path: Some(dir.path().join("cache.json")),
            ..Default::default()
        };
        Self { dir, options }
    }

    fn program(&self) -> std::path::PathBuf {
        self.dir.path().join("peer")
    }

    fn launches(&self) -> usize {
        std::fs::read_to_string(self.dir.path().join("launches"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    fn offers(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("launches.offers")).unwrap()
    }

    fn configure(&self, edit: impl FnOnce(&mut serde_json::Value)) {
        let path = self.options.config_path.as_ref().unwrap();
        let mut config = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        edit(&mut config);
        std::fs::write(path, config.to_string()).unwrap();
    }

    async fn models(&self) -> Vec<String> {
        let listing = list_catalog(&self.options).await.unwrap();
        listing.models.into_iter().map(|row| row.key).collect()
    }
}

#[tokio::test]
async fn silent_target_times_out_without_losing_the_fast_sibling_or_its_cache() {
    use std::time::{Duration, Instant};

    let mut peer = Peer::new("native");
    peer.configure(|config| {
        let mut silent = config["targets"][0].clone();
        silent["id"] = json!("silent");
        silent["env"]["PEER_MODELS"] = json!("silent");
        config["targets"].as_array_mut().unwrap().insert(0, silent);
    });
    peer.options.refresh = true;
    let start = Instant::now();
    let rows = list_with_synthesis(&peer.options).await.unwrap().models;
    let elapsed = start.elapsed();
    assert_eq!(peer.launches(), 2);
    assert!(
        (Duration::from_secs(8)..Duration::from_millis(10_500)).contains(&elapsed),
        "listing took {elapsed:?}"
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, "local/new");

    let cache: serde_json::Value =
        serde_json::from_slice(&std::fs::read(peer.options.cache_path.as_ref().unwrap()).unwrap())
            .unwrap();
    assert_eq!(cache["entries"]["target/local"]["models"][0]["id"], "new");
    assert!(cache["entries"].get("target/silent").is_none());
}

#[tokio::test]
async fn stalled_mcp_discovery_preserves_setup_models_and_cache() {
    use std::time::{Duration, Instant};

    let mut peer = Peer::new("stall-mcp");
    peer.options.refresh = true;
    let start = Instant::now();
    let rows = list_with_synthesis(&peer.options).await.unwrap().models;
    let elapsed = start.elapsed();
    assert_eq!(
        std::fs::read_to_string(peer.dir.path().join("launches.mcp")).unwrap(),
        "acp"
    );
    assert_eq!(
        rows.iter().map(|row| row.key.as_str()).collect::<Vec<_>>(),
        ["local/m-1", "local/m-2"],
        "listing took {elapsed:?}"
    );
    assert!(elapsed < Duration::from_secs(6), "listing took {elapsed:?}");
    for row in &rows {
        assert_eq!(serde_json::to_value(&row.capabilities).unwrap(), json!({}));
    }

    peer.options.refresh = false;
    peer.options.no_probe = true;
    assert_eq!(
        list_with_synthesis(&peer.options).await.unwrap().models,
        rows
    );
    assert_eq!(peer.launches(), 1);
}

#[tokio::test]
async fn upgraded_peer_lists_one_native_face_and_caches_the_detected_version() {
    let mut peer = Peer::new("native");
    assert_eq!(peer.models().await, ["local/new"]);
    let cache: serde_json::Value =
        serde_json::from_slice(&std::fs::read(peer.options.cache_path.as_ref().unwrap()).unwrap())
            .unwrap();
    assert_eq!(cache["entries"]["target/local"]["detected_acp_version"], 2);
    peer.options.no_probe = true;
    let faces = list_with_synthesis(&peer.options).await.unwrap().models;
    assert_eq!(faces.len(), 1);
    assert_eq!(faces[0].key, "local/new");
    assert_eq!(faces[0].acp_version, 2);
    assert_eq!(peer.offers(), "2\n");

    peer.configure(|c| {
        c["targets"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"local","harness_label":"Explicit",
        "transport":"local","command":["not-launched"],"acp_version":2,
        "models":[{"id":"fixed","name":"Fixed"}]}))
    });
    let faces = list_with_synthesis(&peer.options).await.unwrap().models;
    assert_eq!(faces.len(), 1);
    assert_eq!(faces[0].key, "local/fixed");
}

#[tokio::test]
async fn omitted_version_negotiates_both_generations() {
    for mode in ["native", "sparse", "session"] {
        let peer = Peer::new(mode);
        peer.configure(|c| {
            c["targets"][0]
                .as_object_mut()
                .unwrap()
                .remove("acp_version");
        });
        let rows = list_with_synthesis(&peer.options).await.unwrap().models;
        let keys: Vec<_> = rows.iter().map(|row| row.key.as_str()).collect();
        if mode != "session" {
            assert_eq!(keys, ["local/new"]);
            assert_eq!(rows[0].acp_version, 2);
        } else {
            assert_eq!(keys, ["local/m-1", "local/m-2"]);
            assert!(rows.iter().all(|row| row.acp_version == 1));
        }
        assert_eq!(peer.offers(), "2\n");
    }
}

#[tokio::test]
async fn only_alias_rejection_retries_v2_and_native_pins_stay_strict() {
    for (mode, offers) in [("-32022", "2\n"), ("-32602", "2\n2\n")] {
        let peer = Peer::new(mode);
        assert!(peer.models().await.is_empty());
        assert_eq!(peer.offers(), offers);
    }
    for (pin, offers) in [(1, "2\n2\n"), (2, "2\n")] {
        let peer = Peer::new("strict");
        peer.configure(|c| c["targets"][0]["acp_version"] = json!(pin));
        assert_eq!(peer.models().await, ["local/new"]);
        assert_eq!(peer.offers(), offers);
    }
    let peer = Peer::new("-32603");
    assert!(peer.models().await.is_empty());
    assert_eq!(peer.offers(), "2\n");
    let peer = Peer::new("session");
    peer.configure(|c| c["targets"][0]["acp_version"] = json!(2));
    assert!(peer.models().await.is_empty());
    assert_eq!(peer.offers(), "2\n");
}

#[tokio::test]
async fn a_changed_target_executable_is_probed_again_without_refresh() {
    let peer = Peer::new("session");
    let expected = ["local/m-1", "local/m-2"];
    assert_eq!(peer.models().await, expected);
    assert_eq!(peer.launches(), 1);
    assert_eq!(peer.models().await, expected);
    assert_eq!(
        peer.launches(),
        1,
        "an unchanged executable is served from the cache"
    );

    // A rebuilt or replaced executable: different size.
    let mut body = std::fs::read(peer.program()).unwrap();
    body.extend_from_slice(b"# rebuilt\n");
    std::fs::write(peer.program(), &body).unwrap();
    assert_eq!(peer.models().await, expected);
    assert_eq!(
        peer.launches(),
        2,
        "a size change invalidates the cache entry"
    );

    // Same size, new modification time.
    let stamp = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    std::fs::File::options()
        .write(true)
        .open(peer.program())
        .unwrap()
        .set_modified(stamp)
        .unwrap();
    assert_eq!(peer.models().await, expected);
    assert_eq!(
        peer.launches(),
        3,
        "a modification time change invalidates the cache entry"
    );
    assert_eq!(peer.models().await, expected);
    assert_eq!(peer.launches(), 3);
}

#[tokio::test]
async fn mode_only_sessions_expose_the_agent_default_without_claiming_a_model() {
    for (mode, version) in [("mode-only", 1), ("mode-only-v2", 2)] {
        let mut peer = Peer::new(mode);
        let listing = list_catalog(&peer.options).await.unwrap();
        assert_eq!(listing.models.len(), 1, "{mode}");
        let row = &listing.models[0];
        assert_eq!(row.key, "local/default");
        assert_eq!(row.display_name, "Agent default");
        assert!(row.agent_default);
        assert_eq!(row.acp_version, version);
        assert_eq!(row.capabilities.modes.as_ref().unwrap()[0].id, "ask");
        peer.options.no_probe = true;
        assert_eq!(list_catalog(&peer.options).await.unwrap(), listing);
        assert_eq!(peer.offers(), "2\n");
        peer.configure(|c| c["targets"][0]["exclude_models"] = json!(["default"]));
        assert!(peer.models().await.is_empty());
    }
    for mode in ["setup-error", "empty-models"] {
        assert!(Peer::new(mode).models().await.is_empty(), "{mode}");
    }
    let peer = Peer::new("mode-only");
    peer.configure(|c| {
        c["targets"][0]["models"] = json!([{"id":"default", "name":"Agent default"}])
    });
    assert!(!list_catalog(&peer.options).await.unwrap().models[0].agent_default);
    peer.configure(|c| c["targets"][0]["models"] = json!([]));
    assert!(peer.models().await.is_empty());
    assert_eq!(peer.launches(), 0);
}

#[tokio::test]
async fn an_offline_default_does_not_hide_later_model_discovery() {
    let peer = Peer::new("mode-only");
    assert_eq!(peer.models().await, ["local/default"]);
    std::fs::write(peer.dir.path().join("launches.next"), "session").unwrap();
    assert_eq!(peer.models().await, ["local/m-1", "local/m-2"]);
    assert_eq!(peer.models().await, ["local/m-1", "local/m-2"]);
    assert_eq!(peer.launches(), 2, "real models still get cached");
}

#[tokio::test]
async fn a_saved_agent_choice_stays_restorable_but_not_listed_as_a_model() {
    let mut peer = Peer::new("mode-only");
    let list = |listing: roger_acp::catalog::CatalogListing| serde_json::to_value(listing).unwrap();
    assert_eq!(peer.models().await, ["local/default"]);
    std::fs::write(peer.dir.path().join("launches.next"), "session").unwrap();
    for cached in [false, true] {
        peer.options.no_probe = cached;
        let listing = list(list_catalog(&peer.options).await.unwrap());
        assert_eq!(listing["restore_agent_defaults"], json!(["local"]));
        assert_eq!(listing["models"].as_array().unwrap().len(), 2);
    }
    peer.configure(|c| c["targets"][0]["exclude_models"] = json!(["default"]));
    assert!(list(list_catalog(&peer.options).await.unwrap())["restore_agent_defaults"].is_null());
    peer.configure(|c| {
        c["targets"][0]["exclude_models"] = json!([]);
        c["targets"][0]["models"] = json!([{"id":"default","name":"Literal"}]);
    });
    assert!(list(list_catalog(&peer.options).await.unwrap())["restore_agent_defaults"].is_null());
    assert_eq!(peer.launches(), 2);
    let fresh = Peer::new("session");
    assert!(list(list_catalog(&fresh.options).await.unwrap())["restore_agent_defaults"].is_null());
}

#[tokio::test]
async fn a_withdrawn_default_does_not_reappear_at_startup() {
    let mut peer = Peer::new("mode-only");
    assert_eq!(peer.models().await, ["local/default"]);
    std::fs::write(peer.dir.path().join("launches.next"), "empty-models").unwrap();
    assert!(peer.models().await.is_empty());
    peer.options.no_probe = true;
    assert!(peer.models().await.is_empty());
    assert_eq!(peer.launches(), 2);
}

#[tokio::test]
async fn models_fall_back_to_initialize_metadata() {
    let peer = Peer::new("init");
    assert_eq!(peer.models().await, ["local/m-1", "local/m-2"]);
    let init = json!({"_meta":{"modelState":{"availableModels":[
        {"modelId":"m-1","name":"One"},{"modelId":"m-1","name":"Again"},{"modelId":"","name":"None"}]}}});
    let session = json!({"sessionId":"s"});
    let models = roger_acp::catalog::extract_catalog_models(&init, &session, 1);
    assert_eq!(
        models
            .iter()
            .map(|m| (m.id.as_str(), m.name.as_str()))
            .collect::<Vec<_>>(),
        [("m-1", "One")]
    );
    // Session choices win; v2 ignores v1 metadata.
    let chosen = json!({"configOptions":[{"configId":"model","type":"select",
        "options":[{"value":"v","name":"V"}]}]});
    assert_eq!(
        roger_acp::catalog::extract_catalog_models(&init, &chosen, 2)[0].id,
        "v"
    );
    assert!(roger_acp::catalog::extract_catalog_models(&init, &session, 2).is_empty());
}

/// Capability peer: env-driven image evidence, grouped/flat selectors,
/// setup usage snapshots and an optional headless auth step. Zero prompts.
const CAPS_PEER: &str = r#"
import json, os, sys
mode = os.environ.get("CAPS_IMAGE", "true")
if os.environ.get("CAPS_FILE"):
    mode = open(os.environ["CAPS_FILE"]).read().strip()
ver = int(os.environ.get("CAPS_VERSION", "1"))
auth_req = os.environ.get("CAPS_AUTH", "")
auth_advertised = os.environ.get("CAPS_AUTH_ADVERTISED", auth_req)
window = os.environ.get("CAPS_WINDOW", "")
switch = os.environ.get("CAPS_SWITCH", "")
log = os.environ.get("CAPS_LOG", "")
secret = os.environ.get("CAPS_SECRET", "")
authed = False
key = "id" if ver == 1 else "configId"
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        if log:
            with open(log, "a") as f:
                f.write("launch\n")
        if ver == 1:
            caps = {}
            if mode != "absent":
                caps["promptCapabilities"] = {"image": mode == "true", "audio": False}
            r = {"protocolVersion": 1, "agentCapabilities": caps}
        else:
            sess = {} if mode == "absent" else {"prompt": {"image": {} if mode == "true" else None}}
            r = {"protocolVersion": 2, "info": {"name": "caps-peer", "version": "1"},
                 "capabilities": {"session": sess}}
        if auth_advertised:
            r["authMethods"] = [{"id" if ver == 1 else "methodId": auth_advertised,
                                 "type": "agent", "name": "Headless"}]
    elif m in ("authenticate", "auth/login"):
        if (m != ("authenticate" if ver == 1 else "auth/login") or
            msg["params"] != {"methodId": auth_req, "_meta": {"headless": True}}):
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32000, "message": "bad method"}}), flush=True)
            continue
        authed = True
        r = {}
    elif m == "session/new":
        if auth_req and not authed:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32000, "message": "auth required"}}), flush=True)
            continue
        opts = [
            {key: "model", "type": "select", "category": "model", "currentValue": "m-1",
             "options": [{"value": "m-1", "name": "One"}, {"value": "m-2", "name": "Two"}]},
            {key: "thought_level", "type": "select", "category": "thought_level", "currentValue": "high",
             "options": [{"name": "Effort", "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]},
                         {"value": "xhigh", "name": "XHigh"}]},
            {key: "speed", "type": "boolean", "category": "speed", "currentValue": True},
            {key: "mode", "type": "select", "category": "mode", "currentValue": "default",
             "options": [{"value": "default", "name": "Default", "description": "Standard"},
                         {"value": "plan", "name": "Plan"}]},
        ]
        r = {"sessionId": "s1", "configOptions": opts}
        if window == "explicit":
            r["contextWindow"] = 200000
        if window in ("size", "used"):
            u = {"used": 5}
            if window == "size":
                u["size"] = 128000
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1", "update": {"sessionUpdate": "usage_update", **u}}}), flush=True)
        if secret:
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1", "update": {"sessionUpdate": "config_option_update",
                "configOptions": [], "secret": secret}}}), flush=True)
    elif m == "session/close" and switch:
        def update(session_id, **payload):
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": session_id, "update": payload}}), flush=True)
        update("s1", sessionUpdate="usage_update", size=128000)
        model = opts[0] | {"currentValue": "m-2"}
        speed = {key: "fast_selector", "type": "select", "category": "speed",
                 "options": [{"name": "Speeds", "options": [{"value": "fast", "name": "Fast"}]},
                             {"value": "normal", "name": "Normal"}], "currentValue": "fast"}
        update("s1", sessionUpdate="config_option_update", configOptions=[model, speed])
        if switch == "new-size":
            update("s1", sessionUpdate="usage_update", size=256000)
            update("s1", sessionUpdate="usage_update", used=12)
        if switch == "clear-size":
            update("s1", sessionUpdate="usage_update", size=256000)
            update("s1", sessionUpdate="usage_update", size=None)
        update("other", sessionUpdate="usage_update", size=777000)
        r = {}
    elif m == "session/prompt" or m.startswith("work/"):
        raise AssertionError("catalog probe sent a prompt")
    else:
        r = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": r}), flush=True)
"#;

fn caps_target(id: &str, env: &[(&str, &str)], extra: serde_json::Value) -> serde_json::Value {
    let mut t = json!({
        "id": id, "harness_label": id, "acp_version": 1, "transport": "local",
        "command": ["python3", "-c", CAPS_PEER],
        "env": env.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<std::collections::BTreeMap<_, _>>(),
    });
    if let serde_json::Value::Object(extra) = extra {
        for (k, v) in extra {
            t[k] = v;
        }
    }
    t
}

async fn list_with(
    config: &std::path::Path,
    cache: &std::path::Path,
    refresh: bool,
    no_probe: bool,
) -> roger_acp::catalog::CatalogListing {
    list_catalog(&ListOptions {
        config_path: Some(config.to_path_buf()),
        cache_path: Some(cache.to_path_buf()),
        target: None,
        candidate: None,
        refresh,
        no_probe,
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn capability_payload_identical_across_protocol_versions_and_scoped_to_current_model() {
    let tmp = tempfile::tempdir().unwrap();
    let mut rows = Vec::new();
    for ver in ["1", "2"] {
        let config = tmp.path().join(format!("t{ver}.json"));
        std::fs::write(
            &config,
            json!({"targets": [caps_target("caps", &[("CAPS_VERSION", ver), ("CAPS_WINDOW", "size")], json!({}))]}).to_string(),
        )
        .unwrap();
        let listing = list_with(&config, &tmp.path().join(format!("c{ver}")), false, false).await;
        rows.push(listing.models);
    }
    let one = rows[0].iter().find(|r| r.model_id == "m-1").unwrap();
    let two = rows[1].iter().find(|r| r.model_id == "m-1").unwrap();
    assert_eq!(one.capabilities, two.capabilities);
    assert_eq!(one.capabilities.supports_images, Some(true));
    assert_eq!(
        one.capabilities.input_modalities,
        Some(vec!["text".to_string(), "image".to_string()])
    );
    assert_eq!(
        one.capabilities.thinking_levels,
        Some(vec![
            "low".to_string(),
            "high".to_string(),
            "xhigh".to_string()
        ])
    );
    let speed = one.capabilities.speed.as_ref().unwrap();
    assert_eq!(speed.config_id, "speed");
    assert_eq!(speed.kind, "boolean");
    assert_eq!(serde_json::to_value(speed).unwrap()["current"], json!(true));
    assert!(speed.values.is_none());
    let modes = one.capabilities.modes.as_ref().unwrap();
    assert_eq!(
        modes.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["default", "plan"]
    );
    assert_eq!(modes[0].description.as_deref(), Some("Standard"));
    assert_eq!(one.capabilities.context_window, Some(128000));
    // Session-scoped evidence must not leak onto the sibling model.
    let sibling = rows[0].iter().find(|r| r.model_id == "m-2").unwrap();
    assert_eq!(sibling.capabilities.supports_images, Some(true));
    assert!(sibling.capabilities.thinking_levels.is_none());
    assert!(sibling.capabilities.speed.is_none());
    assert!(sibling.capabilities.modes.is_none());
    assert!(sibling.capabilities.context_window.is_none());
}

#[tokio::test]
async fn setup_snapshot_reassigns_selectors_and_only_attributes_current_window() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    for (switch, window) in [
        ("new-size", Some(256000)),
        ("clear-size", None),
        ("switch", None),
    ] {
        std::fs::write(
            &config,
            json!({"targets": [caps_target("caps", &[("CAPS_VERSION", "2"), ("CAPS_SWITCH", switch), ("CAPS_WINDOW", "explicit")], json!({}))]}).to_string(),
        ).unwrap();
        let rows = list_with(&config, &tmp.path().join(switch), false, false)
            .await
            .models;
        let original = &rows
            .iter()
            .find(|r| r.model_id == "m-1")
            .unwrap()
            .capabilities;
        let selected = &rows
            .iter()
            .find(|r| r.model_id == "m-2")
            .unwrap()
            .capabilities;
        assert!(original.speed.is_none());
        assert!(original.context_window.is_none());
        assert!(selected.thinking_levels.is_none());
        assert!(selected.modes.is_none());
        assert_eq!(selected.context_window, window);
        assert_eq!(
            serde_json::to_value(selected.speed.as_ref().unwrap()).unwrap(),
            json!({
                "config_id": "fast_selector", "type": "select", "values": ["fast", "normal"], "current": "fast"
            })
        );
    }
}

#[tokio::test]
async fn image_support_false_absent_true_and_modalities_stay_consistent() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    std::fs::write(
        &config,
        json!({"targets": [
            caps_target("no", &[("CAPS_IMAGE", "false")], json!({})),
            caps_target("unknown", &[("CAPS_IMAGE", "absent")], json!({})),
            caps_target("yes", &[("CAPS_IMAGE", "true")], json!({}))
        ]})
        .to_string(),
    )
    .unwrap();
    let listing = list_with(&config, &tmp.path().join("c"), false, false).await;
    let get = |t: &str| {
        listing
            .models
            .iter()
            .find(|r| r.target == t)
            .unwrap()
            .capabilities
            .clone()
    };
    assert_eq!(get("no").supports_images, Some(false));
    assert_eq!(get("no").input_modalities, Some(vec!["text".to_string()]));
    assert_eq!(get("unknown").supports_images, None);
    assert_eq!(get("unknown").input_modalities, None);
    assert_eq!(get("yes").supports_images, Some(true));
    assert_eq!(
        get("yes").input_modalities,
        Some(vec!["text".to_string(), "image".to_string()])
    );
}

#[tokio::test]
async fn context_window_from_explicit_or_usage_size_never_used() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    std::fs::write(
        &config,
        json!({"targets": [
            caps_target("size", &[("CAPS_WINDOW", "size")], json!({})),
            caps_target("used", &[("CAPS_WINDOW", "used")], json!({})),
            caps_target("explicit", &[("CAPS_WINDOW", "explicit")], json!({})),
            caps_target("none", &[], json!({}))
        ]})
        .to_string(),
    )
    .unwrap();
    let listing = list_with(&config, &tmp.path().join("c"), false, false).await;
    let get = |t: &str| {
        listing
            .models
            .iter()
            .find(|r| r.target == t)
            .unwrap()
            .capabilities
            .context_window
    };
    assert_eq!(get("size"), Some(128000));
    assert_eq!(get("used"), None);
    assert_eq!(get("explicit"), Some(200000));
    assert_eq!(get("none"), None);
}

#[tokio::test]
async fn stale_cache_version_reprobes_and_warm_no_probe_spawns_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    let log = tmp.path().join("launches");
    std::fs::write(
        &config,
        json!({"targets": [caps_target("caps", &[("CAPS_LOG", log.to_str().unwrap())], json!({}))]}).to_string(),
    )
    .unwrap();
    let cache = tmp.path().join("c");
    let first = list_with(&config, &cache, false, false).await;
    assert_eq!(first.models[0].key, "caps/m-1");
    let mut stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cache).unwrap()).unwrap();
    assert_eq!(stored["version"], 4);
    assert!(stored["entries"]["target/caps"].is_object());
    let launches = || std::fs::read_to_string(&log).unwrap().lines().count();
    assert_eq!(list_with(&config, &cache, false, true).await, first);
    assert_eq!(launches(), 1);

    // Even a matching fingerprint and key cannot rescue an obsolete schema.
    stored["version"] = json!(3);
    std::fs::write(&cache, stored.to_string()).unwrap();
    assert!(
        list_with(&config, &cache, false, true)
            .await
            .models
            .is_empty()
    );
    assert_eq!(launches(), 1);
    assert_eq!(list_with(&config, &cache, false, false).await, first);
    assert_eq!(launches(), 2);

    stored["version"] = json!(4);
    stored["entries"]["target/caps"]["fingerprint"] = json!("stale");
    std::fs::write(&cache, stored.to_string()).unwrap();
    assert_eq!(list_with(&config, &cache, false, false).await, first);
    assert_eq!(launches(), 3);
}

#[tokio::test]
async fn steering_policy_is_visible_without_opening_a_donor_or_inventing_a_model() {
    let mut peer = Peer::new("native");
    peer.configure(|c| {
        c["targets"][0]["managed_v1_steering"] = json!(true);
        c["targets"][0]["models"] = json!([{"id":"fixed","name":"Fixed"}]);
    });
    peer.options.no_probe = true;
    let listing = serde_json::to_value(list_catalog(&peer.options).await.unwrap()).unwrap();
    assert_eq!(listing["models"][0]["managed_v1_steering"], true);
    assert_eq!(peer.launches(), 0);

    let peer = Peer::new("mode-only");
    peer.configure(|c| c["targets"][0]["managed_v1_steering"] = json!(true));
    let listing = serde_json::to_value(list_catalog(&peer.options).await.unwrap()).unwrap();
    assert_eq!(listing["models"][0]["agent_default"], true);
    assert!(listing["models"][0].get("managed_v1_steering").is_none());
}

#[tokio::test]
async fn pinned_models_retain_the_detected_version_in_warm_listings() {
    let mut peer = Peer::new("native");
    peer.configure(|c| c["targets"][0]["models"] = json!([{"id":"fixed","name":"Fixed"}]));
    peer.options.refresh = true;
    let fresh = list_catalog(&peer.options).await.unwrap();
    assert_eq!(fresh.models[0].key, "local/fixed");
    assert_eq!(fresh.models[0].acp_version, 2);
    peer.options.refresh = false;
    peer.options.no_probe = true;
    assert_eq!(list_with_synthesis(&peer.options).await.unwrap(), fresh);
    assert_eq!(peer.launches(), 1);
}

#[tokio::test]
async fn pinned_rows_keep_identity_and_gain_capabilities_on_refresh() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    std::fs::write(
        &config,
        json!({"targets": [caps_target("caps", &[], json!({"models": [{"id": "m-1", "name": "Pinned"}]}))]}).to_string(),
    )
    .unwrap();
    let cache = tmp.path().join("c");
    for refresh in [false, true] {
        let cold = list_with(&config, &cache, refresh, true).await;
        assert_eq!(cold.models.len(), 1);
        assert_eq!(cold.models[0].display_name, "Pinned");
        assert!(cold.models[0].capabilities.thinking_levels.is_none());
        assert!(!cache.exists());
    }
    let refreshed = list_with(&config, &cache, true, false).await;
    assert_eq!(refreshed.models.len(), 1);
    assert_eq!(refreshed.models[0].display_name, "Pinned");
    assert_eq!(
        refreshed.models[0].capabilities.thinking_levels,
        Some(vec![
            "low".to_string(),
            "high".to_string(),
            "xhigh".to_string()
        ])
    );
}

#[tokio::test]
async fn identical_label_capability_change_reflected_on_refresh() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    let cache = tmp.path().join("c");
    let caps_file = tmp.path().join("caps.txt");
    std::fs::write(&caps_file, "true").unwrap();
    std::fs::write(
        &config,
        json!({"targets": [caps_target("caps", &[("CAPS_FILE", caps_file.to_str().unwrap())], json!({}))]}).to_string(),
    )
    .unwrap();
    let before = list_with(&config, &cache, false, false).await;
    assert_eq!(before.models[0].capabilities.supports_images, Some(true));
    // Same route, same labels: only the peer's capability evidence changed.
    std::fs::write(&caps_file, "false").unwrap();
    let warm = list_with(&config, &cache, false, true).await;
    assert_eq!(warm.models[0].capabilities.supports_images, Some(true));
    let refreshed = list_with(&config, &cache, true, false).await;
    assert_eq!(
        refreshed.models[0].capabilities.supports_images,
        Some(false)
    );
    assert_eq!(
        refreshed.models[0].display_name,
        before.models[0].display_name
    );
}

#[tokio::test]
async fn optional_auth_method_runs_headless_step_before_session_new() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("t.json");
    std::fs::write(
        &config,
        json!({"targets": [
            caps_target("with-v1", &[("CAPS_AUTH", "method-a")], json!({"auth_method": "method-a", "auth_meta": {"headless": true}})),
            caps_target("with-v2", &[("CAPS_AUTH", "method-a"), ("CAPS_VERSION", "2")], json!({"auth_method": "method-a", "auth_meta": {"headless": true}})),
            caps_target("without", &[("CAPS_AUTH", "method-a")], json!({})),
            caps_target("unadvertised", &[("CAPS_AUTH", "method-a"), ("CAPS_AUTH_ADVERTISED", "method-b")], json!({"auth_method": "method-a", "auth_meta": {"headless": true}}))
        ]})
        .to_string(),
    )
    .unwrap();
    let listing = list_with(&config, &tmp.path().join("c"), false, false).await;
    let observed: std::collections::BTreeSet<_> =
        listing.models.iter().map(|r| r.target.as_str()).collect();
    assert_eq!(observed, ["with-v1", "with-v2"].into_iter().collect());
    // A signed-out target lists no models; say so and pass on how to sign in.
    let signed_out: Vec<_> = listing
        .auth_required
        .iter()
        .map(|t| (t.target.as_str(), t.auth_methods.clone()))
        .collect();
    let methods = json!([{"methodId": "method-a", "type": "agent", "name": "Headless"}]);
    assert_eq!(signed_out, [("without", methods)]);
}

#[tokio::test]
async fn no_probe_reports_unprobed_local_targets_and_maps_configured_aliases() {
    let tmp = tempfile::tempdir().unwrap();
    let peer_script = tmp.path().join("donor.py");
    std::fs::write(
        &peer_script,
        r#"import json, os, sys
kind = os.environ["DONOR_KIND"]
for line in sys.stdin:
    q = json.loads(line)
    m = q["method"]
    if m == "initialize":
        r = dict(protocolVersion=2, capabilities=dict(session={}), info=dict(name="d", version="1"))
    elif m == "session/new":
        if kind == "aliased":
            opts = [dict(value="default", name="Default"), dict(value="alpha", name="Alpha 5.5"), dict(value="beta", name="Beta 5.2")]
            cur = "alpha"
        else:
            opts = [dict(value="suite-code/coder-pro", name="Coder Pro"), dict(value="suite-code/coder-fast", name="Coder Fast")]
            cur = "suite-code/coder-pro"
        r = dict(sessionId="s1", configOptions=[dict(configId="model", category="model", type="select", name="Model", currentValue=cur, options=opts)])
    else:
        r = {}
    print(json.dumps(dict(jsonrpc="2.0", id=q["id"], result=r)), flush=True)
"#,
    )
    .unwrap();
    let config = tmp.path().join("targets.json");
    std::fs::write(
        &config,
        json!({"targets": [
            {
                "id": "aliased",
                "harness": "vendor-a",
                "harness_label": "Vendor A",
                "acp_version": 2,
                "transport": "local",
                "command": ["python3", "-u", peer_script],
                "env": {"DONOR_KIND": "aliased"},
                "model_aliases": {"vendor-alpha-5-5": "alpha", "vendor-beta-5-2": "beta"},
                "exclude_models": ["vendor-beta-*"]
            },
            {
                "id": "prefixed",
                "harness": "vendor-b",
                "harness_label": "Vendor B",
                "acp_version": 1,
                "transport": "local",
                "command": ["python3", "-u", peer_script],
                "env": {"DONOR_KIND": "prefixed"},
                "managed_v1_steering": false,
                "model_prefix": "suite-code/",
                "allow_models": ["coder-pro"]
            },
            {
                "id": "pinned",
                "harness_label": "Pinned",
                "acp_version": 1,
                "transport": "local",
                "command": ["not-launched"],
                "models": [{"id": "exact", "name": "Exact"}]
            },
            {
                "id": "remote",
                "harness_label": "Remote",
                "acp_version": 1,
                "transport": "remote",
                "peer": "local"
            }
        ]})
        .to_string(),
    )
    .unwrap();
    let cache = tmp.path().join("cache.json");

    let cold = list_with(&config, &cache, false, true).await;
    assert_eq!(
        cold.models
            .iter()
            .map(|r| r.key.as_str())
            .collect::<Vec<_>>(),
        ["pinned/exact"]
    );
    let unprobed = cold.unprobed_targets;
    assert_eq!(
        unprobed
            .iter()
            .map(|t| (t.target.as_str(), t.harness.as_str(), t.acp_version))
            .collect::<Vec<_>>(),
        [("aliased", "vendor-a", 2), ("prefixed", "vendor-b", 1)]
    );
    assert_eq!(unprobed[0].exclude_models, ["vendor-beta-*"]);
    assert_eq!(unprobed[1].allow_models, Some(vec!["coder-pro".to_owned()]));

    let probed = list_with(&config, &cache, false, false).await;
    assert!(probed.unprobed_targets.is_empty());
    assert_eq!(
        probed
            .models
            .iter()
            .map(|r| (r.key.as_str(), r.display_name.as_str()))
            .collect::<Vec<_>>(),
        [
            ("aliased/default", "Default"),
            ("aliased/vendor-alpha-5-5", "Alpha 5.5"),
            ("prefixed/coder-pro", "Coder Pro"),
            ("pinned/exact", "Exact"),
        ]
    );

    let warm = list_with(&config, &cache, false, true).await;
    assert_eq!(warm, probed);
}
