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
    ln -s /usr/local/bin/iotdb-tools /iotdb/sbin/iotdb-tools

# 6667: Client RPC | 10720: Raft | 10730: Internal RPC | 18080: REST | 1883: MQTT | 9091: Metrics/Probes
EXPOSE 6667 10720 10730 18080 1883 9091

ENTRYPOINT ["/usr/local/bin/iotdb-datanode"]
CMD ["--host", "0.0.0.0", "--port", "6667", "--rest-port", "18080", "--mqtt-port", "1883", "--metrics-port", "9091", "--data-dir", "/iotdb/data"]
