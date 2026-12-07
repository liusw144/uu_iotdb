use std::collections::BTreeMap;

use iotdb_plugin_host::{PipeEvent, SubscriptionBroker, TopicFormat, TopicMeta};
use tempfile::TempDir;

#[test]
fn subscription_topics_consumer_groups_tablet_and_tsfile_commit_resume() {
    let dir = TempDir::new().unwrap();

    {
        let broker = SubscriptionBroker::open(dir.path()).unwrap();
        broker
            .create_topic(TopicMeta {
                name: "t_realtime".into(),
                path_pattern: "root.sg.**".into(),
                format: TopicFormat::TabletDataSet,
                attributes: BTreeMap::new(),
            })
            .unwrap();
        broker
            .create_topic(TopicMeta {
                name: "t_archive".into(),
                path_pattern: "root.sg.**".into(),
                format: TopicFormat::TsFile,
                attributes: BTreeMap::new(),
            })
            .unwrap();
        assert_eq!(broker.show_topics().len(), 2);

        broker.subscribe("cg1", "c1", "t_realtime").unwrap();
        broker.subscribe("cg2", "c2", "t_realtime").unwrap();
        broker.subscribe("cg_file", "cf1", "t_archive").unwrap();
        assert_eq!(broker.show_subscriptions().len(), 3);

        // Publish 2 tablets and 1 TsFile.
        broker
            .publish(
                "t_realtime",
                PipeEvent::Tablet {
                    commit_index: 1,
                    database: "root.sg".into(),
                    device: "root.sg.d1".into(),
                    payload: vec![1, 2],
                },
            )
            .unwrap();
        broker
            .publish(
                "t_realtime",
                PipeEvent::Tablet {
                    commit_index: 2,
                    database: "root.sg".into(),
                    device: "root.sg.d1".into(),
                    payload: vec![3, 4],
                },
            )
            .unwrap();
        broker
            .publish(
                "t_archive",
                PipeEvent::TsFile {
                    commit_index: 10,
                    database: "root.sg".into(),
                    file_name: "1-0-0-0.tsfile".into(),
                    file_bytes: b"TsFile000004".to_vec(),
                },
            )
            .unwrap();

        // cg1 polls 1 event & commits offset 1; cg2 hasn't committed yet.
        let batch1 = broker.poll("cg1", "t_realtime", 1).unwrap();
        assert_eq!(batch1.len(), 1);
        assert_eq!(batch1[0].commit_index(), 1);
        broker.commit("cg1", "t_realtime", 1).unwrap();

        let file_batch = broker.poll("cg_file", "t_archive", 5).unwrap();
        assert_eq!(file_batch.len(), 1);
        broker.commit("cg_file", "t_archive", 10).unwrap();
    }

    // Restart recovery: cg1 resumes at offset 2, cg2 still sees [1, 2], cg_file is caught up!
    {
        let recovered = SubscriptionBroker::open(dir.path()).unwrap();
        let cg1_next = recovered.poll("cg1", "t_realtime", 10).unwrap();
        assert_eq!(cg1_next.len(), 1);
        assert_eq!(cg1_next[0].commit_index(), 2);

        let cg2_all = recovered.poll("cg2", "t_realtime", 10).unwrap();
        assert_eq!(cg2_all.len(), 2);

        let file_done = recovered.poll("cg_file", "t_archive", 10).unwrap();
        assert!(file_done.is_empty());

        // Cannot drop topic while subscribed.
        assert!(recovered.drop_topic("t_archive").is_err());
        recovered
            .unsubscribe("cg_file", "cf1", "t_archive")
            .unwrap();
        recovered.drop_topic("t_archive").unwrap();
        assert_eq!(recovered.show_topics().len(), 1);
    }
}
