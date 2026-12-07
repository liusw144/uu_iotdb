use std::sync::Arc;

use iotdb_datanode::{ClientRpcServer, MqttBrokerServer};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::reader::TsValue;
use tsfile::DeviceID;

fn encode_mqtt_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn encode_remaining_len(out: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
}

fn build_connect_packet(client_id: &str, user: &str, pass: &str) -> Vec<u8> {
    let mut body = Vec::new();
    encode_mqtt_str(&mut body, "MQTT");
    body.push(4); // MQTT 3.1.1
    body.push(0xC2); // CleanSession + Username + Password
    body.extend_from_slice(&60u16.to_be_bytes());
    encode_mqtt_str(&mut body, client_id);
    encode_mqtt_str(&mut body, user);
    encode_mqtt_str(&mut body, pass);

    let mut pkt = vec![0x10];
    encode_remaining_len(&mut pkt, body.len());
    pkt.extend_from_slice(&body);
    pkt
}

fn build_publish_qos1(topic: &str, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    encode_mqtt_str(&mut body, topic);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.extend_from_slice(payload);

    let mut pkt = vec![0x32]; // PUBLISH QoS 1
    encode_remaining_len(&mut pkt, body.len());
    pkt.extend_from_slice(&body);
    pkt
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mqtt_broker_auth_qos1_publish_and_storage_ingestion() {
    let dir = TempDir::new().unwrap();
    let rpc = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let broker = Arc::new(MqttBrokerServer::new(Arc::clone(&rpc)));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(Arc::clone(&broker).serve(listener, rx));

    // 1. Bad password -> CONNACK 0x04
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&build_connect_packet("c_bad", "root", "wrong"))
            .await
            .unwrap();
        let mut ack = [0u8; 4];
        s.read_exact(&mut ack).await.unwrap();
        assert_eq!(ack, [0x20, 0x02, 0x00, 0x04]);
    }

    // 2. Valid login + QoS 1 JSON publish + PUBACK + PINGREQ/PINGRESP + DISCONNECT
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&build_connect_packet("c1", "root", "root"))
            .await
            .unwrap();
        let mut ack = [0u8; 4];
        s.read_exact(&mut ack).await.unwrap();
        assert_eq!(ack, [0x20, 0x02, 0x00, 0x00]);

        let json_payload = br#"{"device":"root.mqtt.d1","timestamp":1000,"measurements":["temp","ok"],"values":[28.5,true]}"#;
        s.write_all(&build_publish_qos1("root.mqtt.d1", 7, json_payload))
            .await
            .unwrap();
        let mut puback = [0u8; 4];
        s.read_exact(&mut puback).await.unwrap();
        assert_eq!(puback, [0x40, 0x02, 0x00, 0x07]);

        // PINGREQ -> PINGRESP
        s.write_all(&[0xC0, 0x00]).await.unwrap();
        let mut pingresp = [0u8; 2];
        s.read_exact(&mut pingresp).await.unwrap();
        assert_eq!(pingresp, [0xD0, 0x00]);

        // DISCONNECT
        s.write_all(&[0xE0, 0x00]).await.unwrap();
    }

    // 3. Verify ingested data in StorageEngine!
    let region = rpc.storage.get_or_open_tree_region("root.mqtt").unwrap();
    let dev = DeviceID::from_path_str("root.mqtt.d1").unwrap();
    let pts = region.lock().query_series(&dev, "temp", None).unwrap();
    assert_eq!(pts, vec![(1000, TsValue::Double(28.5))]);

    let _ = tx.send(true);
    let _ = handle.await;
}
