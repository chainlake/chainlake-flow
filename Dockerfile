# using root-level lockfile (single source of truth)
FROM python:3.11-slim AS builder

# CN-friendly mirrors (override with --build-arg for non-CN environments).
ARG APT_MIRROR=https://mirrors.tuna.tsinghua.edu.cn
ARG UV_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
ARG RUSTUP_MIRROR=https://mirrors.tuna.tsinghua.edu.cn/rustup
ENV UV_DEFAULT_INDEX=${UV_INDEX_URL} \
    PIP_INDEX_URL=${UV_INDEX_URL} \
    RUSTUP_DIST_SERVER=${RUSTUP_MIRROR} \
    RUSTUP_UPDATE_ROOT=${RUSTUP_MIRROR}

WORKDIR /app

# system deps: Kafka headers + C linker for Rust (maturin needs cc to link .so)
RUN sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources 2>/dev/null; \
    sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list 2>/dev/null; \
    apt-get update && apt-get install -y --no-install-recommends \
    librdkafka-dev \
    curl \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# cargo registry mirror (rsproxy) so `maturin build` doesn't crawl via tunnel
RUN mkdir -p /root/.cargo && printf '[source.crates-io]\nreplace-with = "rsproxy-sparse"\n[source.rsproxy-sparse]\nregistry = "sparse+https://rsproxy.cn/index/"\n' > /root/.cargo/config.toml

# install uv (download to file first: a bare `curl | sh` pipe would silently
# succeed with exit 0 even if the download fails, leaving `uv` missing)
RUN curl -LsSf https://astral.sh/uv/install.sh -o /tmp/uv-install.sh \
    && sh /tmp/uv-install.sh \
    && rm /tmp/uv-install.sh
ENV PATH="/root/.cargo/bin:/root/.local/bin:$PATH"

# copy only dependency files first (for caching)
COPY pyproject.toml uv.lock ./

# create venv (isolated build stage)
RUN uv venv /opt/venv

# install INTO venv explicitly
RUN uv pip install --python /opt/venv/bin/python .

# ---------- chainlake_avro: Rust PyO3 GIL-free Avro encoder ----------
# Bootstrap binary comes from the official CDN (small, one-off); the heavy
# toolchain layers come from RUSTUP_MIRROR (tuna). RUSTUP_DIST_SERVER is
# honored by rustup-init for the toolchain download.
RUN curl --proto '=https' --tlsv1.2 -sSf https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init -o /tmp/rustup-init \
    && chmod +x /tmp/rustup-init \
    && /tmp/rustup-init -y --profile minimal --default-toolchain stable --no-modify-path \
    && rm /tmp/rustup-init
COPY chainlake_avro /app/chainlake_avro
RUN uv pip install maturin --python /opt/venv/bin/python \
    && cd /app/chainlake_avro \
    && /opt/venv/bin/maturin build --release -o /tmp/wheels \
    && uv pip install /tmp/wheels/chainlake_avro-*.whl --python /opt/venv/bin/python \
    && rm -rf /tmp/wheels /app/chainlake_avro/target

# ---------------- runtime ----------------
FROM python:3.11-slim

ARG APT_MIRROR=https://mirrors.tuna.tsinghua.edu.cn

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH=/app

WORKDIR /app

# runtime Kafka lib only
RUN sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources 2>/dev/null; \
    sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list 2>/dev/null; \
    apt-get update && apt-get install -y --no-install-recommends \
    librdkafka1 \
    && rm -rf /var/lib/apt/lists/*

# copy ONLY final env (no pip install in runtime)
COPY --from=builder /opt/venv /opt/venv

# copy application code last (max cache efficiency)
COPY rpcstream /app/rpcstream
COPY flows /app/flows

CMD ["rpcstream"]