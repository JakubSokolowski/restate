FROM debian:bookworm-slim

ARG BUN_VERSION=1.4.5
ARG HEGEL_VERSION=0.6.3
ARG RESTATE_VERSION=v1.8.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip libstdc++6 xz-utils \
    && curl -fsSL "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64-baseline.zip" -o /tmp/bun.zip \
    && unzip -oq /tmp/bun.zip -d /tmp/bun \
    && install -m 0755 /tmp/bun/bun-linux-x64-baseline/bun /usr/local/bin/bun \
    && curl -fsSL "https://github.com/restatedev/restate/releases/download/${RESTATE_VERSION}/restatectl-x86_64-unknown-linux-musl.tar.xz" -o /tmp/restatectl.tar.xz \
    && mkdir -p /tmp/restatectl-extract \
    && tar -xJf /tmp/restatectl.tar.xz -C /tmp/restatectl-extract --strip-components=1 \
    && install -m 0755 /tmp/restatectl-extract/restatectl /usr/local/bin/restatectl \
    && rm -rf /tmp/bun /tmp/bun.zip /tmp/restatectl-extract /tmp/restatectl.tar.xz /var/lib/apt/lists/*

WORKDIR /app
RUN printf '{"name":"savescum-driver","private":true}\n' > /app/package.json \
    && /usr/local/bin/bun add "@hegeldev/hegel@${HEGEL_VERSION}" "@hegeldev/hegel-linux-x64@${HEGEL_VERSION}"
COPY jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz
COPY driver.ts /app/driver.ts

ENTRYPOINT ["/usr/local/bin/bun", "run", "/app/driver.ts"]
