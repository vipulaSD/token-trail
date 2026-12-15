# syntax=docker/dockerfile:1

FROM node:24.20.0-bookworm-slim AS web-builder
WORKDIR /app/web

RUN corepack enable && corepack prepare pnpm@12.29.0 --activate

COPY web/package.json web/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile

COPY web/ ./
RUN pnpm build

FROM rust:1.100.1-bookworm AS rust-builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
COPY --from=web-builder /app/web/dist ./web/dist

RUN cargo build --release --locked \
    && find target -name 'libduckdb.so' -exec cp {} /tmp/libduckdb.so \; -quit

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=rust-builder /app/target/release/token-trail /usr/local/bin/token-trail
COPY --from=rust-builder /tmp/libduckdb.so /usr/lib/libduckdb.so

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/token-trail"]
