use roger_acp::catalog::{ListOptions, list_catalog, list_with_synthesis};
use serde_json::json;

#[tokio::test]
async fn synthesized_faces_follow_filters_and_do_not_shadow_native_routes() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("targets.json");
    let local = |id: &str, version, model: &str| {
        json!({
            "id":id, "harness_label":id, "acp_version":version, "transport":"local",
            "command":["not-launched"], "exclude_models":["hidden"],
            "models":[{"id":model,"name":"Model"},{"id":"hidden","name":"Hidden"}]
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
    let mut expected = native.models;
    let mut extra = expected[0].clone();
    extra.key = "acp2/worker/family/a".into();
    extra.acp_version = 2;
    expected.insert(1, extra);
    assert_eq!(faces.models, expected);
}

/// Record offers separately from launches: a successful downgrade needs
/// neither a fresh process nor a second handshake.
const PEER: &str = r#"#!/usr/bin/env python3
import json, os, sys
with open(os.environ["PEER_LAUNCHES"], "a") as log:
    log.write("launch\n")
mode = os.environ["PEER_MODELS"]
models = [{"modelId": "m-1", "name": "One"}, {"modelId": "m-2", "name": "Two"}]
for line in sys.stdin:
    msg = json.loads(line)
    if "id" not in msg:
        continue
    if msg["method"] == "initialize":
        version = msg["params"]["protocolVersion"]
        with open(os.environ["PEER_LAUNCHES"] + ".offers", "a") as log:
            print(version, file=log)
        if version == 2 and mode.startswith("-"):
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],
                              "error":{"code":int(mode),"message":"rejected"}}), flush=True)
            break
        result = {"protocolVersion": 1, "agentCapabilities": {}}
        if mode == "native" and version == 2:
            result = {"protocolVersion":2,"capabilities":{"session":{}}}
        if mode == "init":
            result["_meta"] = {"modelState": {"currentModelId": "m-1", "availableModels": models}}
    elif msg["method"] == "session/new":
        result = {"sessionId": "s"}
        if mode == "native":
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
async fn upgraded_peer_lists_one_native_face_and_caches_the_detected_version() {
    let mut peer = Peer::new("native");
    assert_eq!(peer.models().await, ["acp2/local/new"]);
    let cache: serde_json::Value =
        serde_json::from_slice(&std::fs::read(peer.options.cache_path.as_ref().unwrap()).unwrap())
            .unwrap();
    assert_eq!(cache["entries"]["acp1/local"]["detected_acp_version"], 2);
    peer.options.no_probe = true;
    let faces = list_with_synthesis(&peer.options).await.unwrap().models;
    assert_eq!(faces.len(), 1);
    assert_eq!(faces[0].key, "acp2/local/new");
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
    assert_eq!(faces[0].key, "acp2/local/fixed");
}

#[tokio::test]
async fn omitted_version_negotiates_both_generations() {
    for mode in ["native", "session"] {
        let peer = Peer::new(mode);
        peer.configure(|c| {
            c["targets"][0]
                .as_object_mut()
                .unwrap()
                .remove("acp_version");
        });
        let rows = list_with_synthesis(&peer.options).await.unwrap().models;
        let keys: Vec<_> = rows.iter().map(|row| row.key.as_str()).collect();
        if mode == "native" {
            assert_eq!(keys, ["acp2/local/new"]);
        } else {
            assert_eq!(
                keys,
                [
                    "acp1/local/m-1",
                    "acp2/local/m-1",
                    "acp1/local/m-2",
                    "acp2/local/m-2"
                ]
            );
        }
        assert_eq!(peer.offers(), "2\n");
    }
}

#[tokio::test]
async fn only_negotiation_rejections_retry_and_native_pins_stay_strict() {
    for mode in ["-32022", "-32602"] {
        let peer = Peer::new(mode);
        assert_eq!(peer.models().await, ["acp1/local/m-1", "acp1/local/m-2"]);
        assert_eq!(peer.offers(), "2\n1\n");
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
    let expected = ["acp1/local/m-1", "acp1/local/m-2"];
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
async fn models_fall_back_to_initialize_metadata() {
    let peer = Peer::new("init");
    assert_eq!(peer.models().await, ["acp1/local/m-1", "acp1/local/m-2"]);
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
