FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked && strip target/release/mqtt-kafka-ingress

FROM debian:bookworm-slim
COPY --from=build /src/target/release/mqtt-kafka-ingress /usr/local/bin/
USER 10001:10001
EXPOSE 1883 9090
ENTRYPOINT ["/usr/local/bin/mqtt-kafka-ingress"]
