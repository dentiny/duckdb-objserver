# syntax=docker/dockerfile:1

ARG RUST_IMAGE=rust:1-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim
ARG DUCKDB_VERSION=2.0.1

FROM ${RUST_IMAGE} AS builder
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --workspace --bins

FROM ${RUNTIME_IMAGE} AS runtime
ARG DUCKDB_VERSION
ARG TARGETARCH

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

# Install matching DuckDB CLI binary for amd64 or arm64.
RUN set -eux; \
    case "${TARGETARCH}" in \
        amd64) DUCKDB_ARCH="amd64" ;; \
        arm64) DUCKDB_ARCH="arm64" ;; \
        *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb-cli-linux-${DUCKDB_ARCH}.tar.gz" -o /tmp/duckdb.tar.gz; \
    tar -xzf /tmp/duckdb.tar.gz -C /usr/local/bin duckdb; \
    chmod 0755 /usr/local/bin/duckdb; \
    rm -f /tmp/duckdb.tar.gz; \
    /usr/local/bin/duckdb --version

# Pre-bake required DuckDB extensions so runtime pods require no outbound extension downloads.
ENV DUCKDB_EXTENSION_DIR=/opt/duckdb/extensions
RUN mkdir -p "${DUCKDB_EXTENSION_DIR}" /tmp/duckdb \
    && /usr/local/bin/duckdb -no-agent -batch \
        -c "SET extension_directory = '${DUCKDB_EXTENSION_DIR}';" \
        -c "INSTALL cache_httpfs FROM community;" \
        -c "INSTALL duck_schema FROM community;" \
        -c "INSTALL duckdb_object_storage FROM community;" \
        -c "INSTALL observefs FROM community;" \
        -c "INSTALL quack;" \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin duckdb \
    && chown -R 10001:10001 /opt/duckdb /tmp/duckdb

COPY --from=builder /src/target/release/duckdb-objserver /usr/local/bin/duckdb-objserver
COPY --from=builder /src/target/release/duckdb-objclient /usr/local/bin/duckdb-objclient

USER 10001:10001
EXPOSE 9494

ENTRYPOINT ["/usr/local/bin/duckdb-objserver"]
CMD ["--extension-dir", "/opt/duckdb/extensions", "--temp-dir", "/tmp/duckdb"]
