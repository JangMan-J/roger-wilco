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
