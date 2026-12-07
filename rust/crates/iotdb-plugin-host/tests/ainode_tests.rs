use std::collections::BTreeMap;

use iotdb_plugin_host::{
    AINodeInfo, AINodeManager, AINodeStatus, InferenceRequest, ModelCategory, ModelMeta,
    ModelStatus,
};

#[test]
fn ainode_registration_model_crud_and_call_inference() {
    let mgr = AINodeManager::default();
    assert!(mgr.show_models().len() >= 4);

    // 1. Register AINode endpoint (Python iotdb-core/ainode process).
    mgr.register_ainode(AINodeInfo {
        node_id: 1001,
        host: "127.0.0.1".into(),
        port: 10810,
        status: AINodeStatus::Running,
    })
    .unwrap();
    assert_eq!(mgr.show_ainodes().len(), 1);

    // 2. Register user-defined model & call inference.
    mgr.register_model(ModelMeta {
        model_id: "my_linear".into(),
        category: ModelCategory::UserDefined,
        model_type: "LINEAR".into(),
        uri: Some("file:///models/my_linear.pt".into()),
        status: ModelStatus::Active,
        attributes: BTreeMap::new(),
    })
    .unwrap();

    let res = mgr
        .call_inference(&InferenceRequest {
            model_id: "my_linear".into(),
            input_series: vec![(100, 10.0), (200, 20.0), (300, 30.0)],
            output_length: 2,
            options: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(res.predictions, vec![(400, 40.0), (500, 50.0)]);

    // Built-in model cannot be dropped; user model can.
    assert!(mgr.drop_model("timer_xl").is_err());
    mgr.drop_model("my_linear").unwrap();
    mgr.remove_ainode(1001).unwrap();
    assert!(mgr.show_ainodes().is_empty());
}
