FROM rust:1.100.0-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release --bins

FROM debian:bookworm-slim
RUN useradd --system --create-home --uid 10001 treereplication
WORKDIR /opt/treereplication
COPY --from=build /src/target/release/tree-server /opt/treereplication/bin/tree-server
COPY --from=build /src/target/release/tree-client /opt/treereplication/bin/tree-client
COPY integrations/tamias/run-node.sh integrations/tamias/run-client.sh /opt/treereplication/bin/
RUN chmod 0555 /opt/treereplication/bin/run-node.sh /opt/treereplication/bin/run-client.sh
ENV PATH="/opt/treereplication/bin:${PATH}"
USER 10001:10001
ENTRYPOINT ["tree-server"]
