# syntax=docker/dockerfile:1
FROM rust:1.99.1-alpine@sha256:44819b27be4c97b0e4d7203bd2e02c4820f97700211b6a37fb4c246a2de59383 AS build
RUN apk add --no-cache build-base cmake perl linux-headers
WORKDIR /src
COPY . .
ARG TARGETARCH
RUN --mount=type=cache,id=superheavy-cargo-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=superheavy-target-${TARGETARCH},target=/src/target \
    CARGO_PROFILE_RELEASE_STRIP=true cargo build --release --locked -p superheavy \
    && cp target/release/superheavy /superheavy

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
LABEL org.opencontainers.image.title="superheavy" \
      org.opencontainers.image.description="A read layer in front of Snowflake." \
      org.opencontainers.image.source="https://github.com/superheavy-dev/superheavy" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /superheavy /usr/local/bin/superheavy
EXPOSE 8085 9090
ENTRYPOINT ["/usr/local/bin/superheavy"]
