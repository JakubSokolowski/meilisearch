FROM debian:bookworm-slim

ARG BUN_VERSION=1.3.13

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip \
    && curl -fsSL "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64-baseline.zip" -o /tmp/bun.zip \
    && unzip -oq /tmp/bun.zip -d /tmp/bun \
    && install -m 0755 /tmp/bun/bun-linux-x64-baseline/bun /usr/local/bin/bun \
    && rm -rf /tmp/bun /tmp/bun.zip /var/lib/apt/lists/*

WORKDIR /app
COPY savescum.ts /app/savescum.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["/usr/local/bin/bun", "run", "/app/driver.ts"]
