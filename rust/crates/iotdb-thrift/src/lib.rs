// Ported from: iotdb-protocol/thrift-{commons,datanode,confignode,consensus,ainode}/src/main/thrift/*.thrift
//! Generated Rust Thrift types for all 7 Apache IoTDB 2.0.12 Thrift IDLs via `pilota-build`.

#![allow(
    clippy::all,
    unsafe_code,
    warnings,
    unused_imports,
    dead_code,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals
)]

pub use pilota;

include!(concat!(env!("OUT_DIR"), "/iotdb_thrift_gen.rs"));

pub use iotdb_thrift_gen::{
    ainode, client, common, confignode, datanode, iotconsensus, iotconsensusv2,
};
