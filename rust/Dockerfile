# Multi-stage Dockerfile for UU-IoTDB (Pure Rust, zero JRE required)
FROM rust:1-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config build-essential cmake ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    rustup component add rustfmt

WORKDIR /src
COPY rust ./rust
COPY iotdb-protocol ./iotdb-protocol

RUN cargo build --manifest-path rust/Cargo.toml --release \
    -p iotdb-datanode -p iotdb-confignode -p iotdb-tools

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates wget && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /iotdb
RUN mkdir -p /iotdb/sbin /iotdb/conf /iotdb/data /iotdb/logs /iotdb/ext/udf /iotdb/ext/trigger /iotdb/ext/pipe

COPY --from=builder /src/rust/target/release/iotdb-datanode /usr/local/bin/iotdb-datanode
COPY --from=builder /src/rust/target/release/iotdb-confignode /usr/local/bin/iotdb-confignode
COPY --from=builder /src/rust/target/release/iotdb-tools /usr/local/bin/iotdb-tools
RUN ln -s /usr/local/bin/iotdb-datanode /iotdb/sbin/iotdb-datanode && \
    ln -s /usr/local/bin/iotdb-confignode /iotdb/sbin/iotdb-confignode && \
    ln -s /usr/local/bin/iotdb-tools /iotdb/sbin/iotdb-tools && \
    printf "# UU-IoTDB v0.6.0 default runtime configuration\ndn_rpc_address=0.0.0.0\ndn_rpc_port=6667\nslow_query_ms=5000\nquery_timeout_ms=60000\nmemtable_flush_mb=256\nmemory_budget_mb=2048\n" > /iotdb/conf/iotdb-system.properties

# 6667: Client RPC | 10710: CN Control/Thrift | 10720: CN Raft | 10730: DN Internal RPC | 10760: DN IoTConsensus | 18080: REST | 1883: MQTT | 9091: Metrics/Probes
EXPOSE 6667 10710 10720 10730 10760 18080 1883 9091

ENTRYPOINT ["/usr/local/bin/iotdb-datanode"]
CMD ["--config", "/iotdb/conf/iotdb-system.properties", "--host", "0.0.0.0", "--port", "6667", "--rest-port", "18080", "--mqtt-port", "1883", "--metrics-port", "9091", "--data-dir", "/iotdb/data"]
