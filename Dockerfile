# ekos-cdc container image. Oracle Instant Client is not redistributable, so it is not downloaded here:
# put the unzipped Instant Client (Basic or Basic Light, 19 or later) in ./instantclient/ before
# building. The image is then yours to keep private or to publish under Oracle's terms.
#
#   docker build -t ekos-cdc .
#   docker run --rm -v $PWD/erp.properties:/etc/ekos-cdc/erp.properties -v ekos-cdc-state:/var/lib/ekos-cdc \
#     ekos-cdc run --config /etc/ekos-cdc/erp.properties
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY conformance conformance
RUN cargo build --release -p ekos-cdc

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends libaio1 ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --home /var/lib/ekos-cdc ekoscdc \
 && mkdir -p /var/lib/ekos-cdc && chown ekoscdc /var/lib/ekos-cdc
COPY instantclient/ /opt/oracle/instantclient/
ENV LD_LIBRARY_PATH=/opt/oracle/instantclient
COPY --from=build /src/target/release/ekos-cdc /usr/local/bin/ekos-cdc
USER ekoscdc
WORKDIR /var/lib/ekos-cdc
ENTRYPOINT ["ekos-cdc"]
CMD ["--help"]
