#!/usr/bin/env python3
"""Render eRPC `upstreams:` from the public endpoint catalog.

Fetches https://evm-public-endpoints.erpc.cloud/ (1025 chains / ~1848
endpoints), filters the configured chain IDs, and emits an eRPC-compatible
`upstreams:` YAML block. On any fetch/parse failure it falls back to the
committed snapshot (upstreams.fallback.yaml) so a dead catalog can never
CrashLoop the gateway -- that exact outage is why the static list existed.

Usage:
    render_upstreams.py --chains 1,56 --out upstreams.yaml
    render_upstreams.py --chains 1,56 --template erpc.template.yaml \
        --out erpc.yaml
"""

from __future__ import annotations

import argparse
import re
import sys
import urllib.request


CATALOG_URL = "https://evm-public-endpoints.erpc.cloud/"
FETCH_TIMEOUT_SEC = 25


def slugify(url: str) -> str:
    host = re.sub(r"^https?://", "", url).split("/")[0].split("?")[0]
    host = host.split("@")[-1].split(":")[0]
    parts = [p for p in re.split(r"[^a-z0-9]+", host.lower()) if p]
    # drop leading www, keep it short but unique
    if parts and parts[0] == "www":
        parts = parts[1:]
    return "-".join(parts) or "unknown"


def fetch_catalog(url: str) -> dict:
    import json

    req = urllib.request.Request(url, headers={"User-Agent": "chainlake-erpc-render/1.0"})
    with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT_SEC) as resp:
        return json.load(resp)


def build_entries(catalog: dict, chain_ids: list[int]) -> list[tuple[str, str, int]]:
    seen: set[str] = set()
    used_ids: set[str] = set()
    entries: list[tuple[str, str, int]] = []
    for cid in chain_ids:
        node = catalog.get(str(cid), {})
        for ep in node.get("endpoints", []) or []:
            ep = (ep or "").strip()
            if not ep.startswith("https://"):
                continue
            ep = ep.rstrip("/")
            if ep in seen:
                continue
            seen.add(ep)
            chain_slug = "eth" if cid == 1 else f"chain{cid}"
            uid = f"{chain_slug}-{slugify(ep)}"
            n = 2
            base_uid = uid
            while uid in used_ids:  # same host, different path/query (variants)
                uid = f"{base_uid}-{n}"
                n += 1
            used_ids.add(uid)
            entries.append((uid, ep, cid))
    return entries


def render_yaml(entries: list[tuple[str, str, int]]) -> str:
    lines = ["    upstreams:"]
    for uid, endpoint, chain_id in entries:
        lines.append(f"      - id: {uid}")
        lines.append(f"        endpoint: {endpoint}")
        lines.append("        evm:")
        lines.append(f"          chainId: {chain_id}")
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog-url", default=CATALOG_URL)
    ap.add_argument("--chains", default="1,56")
    ap.add_argument("--fallback", default="upstreams.fallback.yaml")
    ap.add_argument("--template", default=None)
    ap.add_argument("--out", default="upstreams.yaml")
    ap.add_argument("--placeholder", default="# __UPSTREAMS__")
    args = ap.parse_args()

    chain_ids = [int(c) for c in args.chains.split(",") if c.strip()]
    try:
        catalog = fetch_catalog(args.catalog_url)
        entries = build_entries(catalog, chain_ids)
        if not entries:
            raise ValueError("catalog returned zero usable endpoints")
        print(f"catalog ok: {len(entries)} endpoints for chains {chain_ids}")
    except Exception as exc:  # noqa: BLE001 -- fallback must never fail
        print(f"catalog fetch failed ({exc}); using fallback {args.fallback}")
        with open(args.fallback) as fh:
            block = fh.read()
        if args.template:
            return write_template(args.template, block, args.placeholder, args.out)
        with open(args.out, "w") as fh:
            fh.write(block if block.endswith("\n") else block + "\n")
        return 0

    block = render_yaml(entries)
    if args.template:
        return write_template(args.template, block, args.placeholder, args.out)
    with open(args.out, "w") as fh:
        fh.write(block)
    return 0


def write_template(template_path: str, block: str, placeholder: str, out_path: str) -> int:
    with open(template_path) as fh:
        template = fh.read()
    # Replace the whole placeholder LINE (not just the token) so the block's
    # own indentation is preserved exactly.
    marker = placeholder.strip()
    out_lines: list[str] = []
    replaced = False
    for line in template.split("\n"):
        if line.strip() == marker:
            out_lines.append(block.rstrip("\n"))
            replaced = True
        else:
            out_lines.append(line)
    if not replaced:
        print(f"placeholder {placeholder!r} not found in {template_path}")
        return 2
    with open(out_path, "w") as fh:
        fh.write("\n".join(out_lines))
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
