# The base's glibc must be no newer than the runtime's.
FROM rust:1.98.1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler
WORKDIR /src
COPY . .
RUN CARGO_PROFILE_RELEASE_STRIP=true cargo build --release --locked -p n6k-fusion-cli

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --home-dir /app --create-home --shell /usr/sbin/nologin n6k
COPY --from=build /src/target/release/n6k-fusion /usr/local/bin/n6k-fusion
COPY examples/quickstart /tmp/quickstart
RUN cd /tmp/quickstart && n6k-fusion --connections connections.yml --perms perms.yml --no-auth --check \
    && rm -r /tmp/quickstart
USER n6k
WORKDIR /app
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/n6k-fusion"]
CMD ["--connections", "/app/connections.yml", "--perms", "/app/perms.yml"]
