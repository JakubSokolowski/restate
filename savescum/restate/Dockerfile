FROM debian:bookworm-slim

ARG RESTATE_VERSION=v1.8.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl xz-utils \
    && curl -fsSL "https://github.com/restatedev/restate/releases/download/${RESTATE_VERSION}/restate-server-x86_64-unknown-linux-musl.tar.xz" -o /tmp/restate-server.tar.xz \
    && mkdir -p /tmp/restate-extract \
    && tar -xJf /tmp/restate-server.tar.xz -C /tmp/restate-extract --strip-components=1 \
    && install -m 0755 /tmp/restate-extract/restate-server /usr/local/bin/restate-server \
    && rm -rf /tmp/restate-extract /tmp/restate-server.tar.xz /var/lib/apt/lists/*

COPY restate1.toml /etc/restate/restate1.toml
COPY restate2.toml /etc/restate/restate2.toml
COPY restate3.toml /etc/restate/restate3.toml
COPY restate-single.toml /etc/restate/restate-single.toml

RUN /usr/local/bin/restate-server --config-file /etc/restate/restate1.toml --dump-config >/dev/null \
    && /usr/local/bin/restate-server --config-file /etc/restate/restate2.toml --dump-config >/dev/null \
    && /usr/local/bin/restate-server --config-file /etc/restate/restate3.toml --dump-config >/dev/null \
    && /usr/local/bin/restate-server --config-file /etc/restate/restate-single.toml --dump-config >/dev/null

ENTRYPOINT ["/usr/local/bin/restate-server"]
