# Multi-stage Dockerfile for Apache IoTDB 2.0.12 (Rust edition, zero JRE required)
FROM rust:1.85-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config build-essential cmake ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY rust ./rust
COPY iotdb-protocol ./iotdb-protocol

RUN cargo build --manifest-path rust/Cargo.toml --release \
    -p iotdb-datanode -p iotdb-confignode -p iotdb-tools

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /iotdb
RUN mkdir -p /iotdb/sbin /iotdb/conf /iotdb/data /iotdb/logs /iotdb/ext/udf /iotdb/ext/trigger /iotdb/ext/pipe

COPY --from=builder /src/rust/target/release/iotdb-datanode /iotdb/sbin/iotdb-datanode
COPY --from=builder /src/rust/target/release/iotdb-confignode /iotdb/sbin/iotdb-confignode
COPY --from=builder /src/rust/target/release/iotdb-tools /iotdb/sbin/iotdb-tools

# 6667: Client RPC | 10710: ConfigNode | 18080: REST | 1883: MQTT | 9091: Metrics
EXPOSE 6667 10710 18080 1883 9091

ENTRYPOINT ["/iotdb/sbin/iotdb-datanode"]
CMD ["--data-dir", "/iotdb/data", "--rpc-address", "0.0.0.0:6667"]
