use bytes::BytesMut;
use iotdb_thrift::pilota::thrift::binary::TAsyncBinaryProtocol;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactInputProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::Message;
use iotdb_thrift::{ainode, client, common, confignode, datanode, iotconsensus, iotconsensusv2};

#[test]
fn all_7_idl_modules_present_and_binary_compact_roundtrip() {
    // 1. common.thrift
    let status = common::TsStatus {
        code: 200,
        message: Some("OK".into()),
        ..Default::default()
    };
    let mut bin_buf = BytesMut::new();
    {
        let mut proto = TBinaryProtocol::new(&mut bin_buf, true);
        status.encode(&mut proto).expect("binary encode TsStatus");
    }
    let mut bin_slice = bin_buf.freeze();
    let decoded_bin = {
        let mut proto = TBinaryProtocol::new(&mut bin_slice, true);
        common::TsStatus::decode(&mut proto).expect("binary decode TsStatus")
    };
    assert_eq!(decoded_bin.code, 200);
    assert_eq!(decoded_bin.message.as_deref(), Some("OK"));

    // Compact protocol roundtrip
    let mut cmp_buf = BytesMut::new();
    {
        let mut proto = TCompactOutputProtocol::new(&mut cmp_buf, true);
        status.encode(&mut proto).expect("compact encode TsStatus");
    }
    let mut cmp_slice = cmp_buf.freeze();
    let decoded_cmp = {
        let mut proto = TCompactInputProtocol::new(&mut cmp_slice);
        common::TsStatus::decode(&mut proto).expect("compact decode TsStatus")
    };
    assert_eq!(decoded_cmp.code, 200);
    assert_eq!(decoded_cmp.message.as_deref(), Some("OK"));

    // 2-7. Compile-time existence check for types from every remaining IDL
    let _req = client::TsOpenSessionReq::default();
    let _dn = datanode::TCreateDataRegionReq::default();
    let _cn = confignode::TDataNodeRegisterReq::default();
    let _ic1 = iotconsensus::TSyncLogEntriesReq::default();
    let _ic2 = iotconsensusv2::TSetActiveReq::default();
    let _ai = ainode::TShowModelsResp::default();
    let _ = std::any::type_name::<TAsyncBinaryProtocol<()>>();
}
