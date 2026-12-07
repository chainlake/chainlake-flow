# using root-level lockfile (single source of truth)
FROM python:3.11-slim AS builder

# CN-friendly mirrors (override with --build-arg for non-CN environments).
ARG APT_MIRROR=https://mirrors.tuna.tsinghua.edu.cn
ARG UV_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
ENV UV_DEFAULT_INDEX=${UV_INDEX_URL} \
    PIP_INDEX_URL=${UV_INDEX_URL}

WORKDIR /app

# system deps: Kafka headers + C linker + Rust toolchain for maturin.
# rustc/cargo come from trixie-backports (trixie main only ships 1.85, but
# the Avro crate tree needs >= 1.88 for let-chains). No rustup download is
# needed, which also removes a whole class of CI flakiness (see git history).
RUN MIRROR="${APT_MIRROR%/}"; case "$MIRROR" in */debian) ;; *) MIRROR="$MIRROR/debian";; esac; printf 'Types: deb\nURIs: %s\nSuites: trixie-backports\nComponents: main\n' "$MIRROR" > /etc/apt/sources.list.d/backports.sources \
    && sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources 2>/dev/null; \
    sed -i "s|https\?://deb.debian.org|${APT_MIRROR}|g; s|https\?://security.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list 2>/dev/null; \
    for i in 1 2 3; do apt-get update && break || sleep 15; done; \
    apt-get install -y --no-install-recommends librdkafka-dev curl gcc \
    && apt-get install -y --no-install-recommends -t trixie-backports rustc cargo \
    && rm -rf /var/lib/apt/lists/*

# cargo registry mirror (rsproxy) so `maturin build` doesn't crawl via tunnel
RUN mkdir -p /root/.cargo && printf '[source.crates-io]\nreplace-with = "rsproxy-sparse"\n[source.rsproxy-sparse]\nregistry = "sparse+https://rsproxy.cn/index/"\n' > /root/.cargo/config.toml

# install uv (download to file first: a bare `curl | sh` pipe would silently
# succeed with exit 0 even if the download fails, leaving `uv` missing)
RUN curl -LsSf https://astral.sh/uv/install.sh -o /tmp/uv-install.sh \
    && sh /tmp/uv-install.sh \
    && rm /tmp/uv-install.sh
ENV PATH="/root/.local/bin:$PATH"

# copy only dependency files first (for caching)
COPY pyproject.toml uv.lock ./

# create venv (isolated build stage)
RUN uv venv /opt/venv

# install INTO venv explicitly
RUN uv pip install --python /opt/venv/bin/python .

# ---------- chainlake_avro: Rust PyO3 GIL-free Avro encoder ----------
# Uses the distro rustc/cargo from trixie-backports (installed above).
# Deliberately no rustup download: third-party CDN + manifest fetches have
# repeatedly broken CI (tuna reset connections; static.rust-lang.org layout
# drift), while distro packages are pinned and mirror-friendly.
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