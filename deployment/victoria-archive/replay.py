#!/usr/bin/env python3
"""Verify a downloaded S3 batch and optionally replay it to Victoria."""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path
from urllib.parse import urlsplit


MAX_PAYLOAD = 4 << 20
ROUTES = {
    "/v1/metrics": "/opentelemetry/v1/metrics",
    "/insert/opentelemetry/v1/metrics": "/opentelemetry/v1/metrics",
    "/api/v1/write": "/api/v1/write",
    "/insert/jsonline": "/insert/jsonline",
    "/v1/logs": "/insert/opentelemetry/v1/logs",
    "/insert/opentelemetry/v1/logs": "/insert/opentelemetry/v1/logs",
    "/v1/traces": "/insert/opentelemetry/v1/traces",
    "/insert/opentelemetry/v1/traces": "/insert/opentelemetry/v1/traces",
}
ALLOWED_HEADERS = {
    "content-type", "content-encoding", "x-prometheus-remote-write-version",
    "vl-stream-fields", "vl-time-field", "vl-msg-field", "accountid", "projectid",
}


def read_batch(filename):
    with filename.open("rb") as obj:
        line = obj.readline(32 << 10)
        if not line.endswith(b"\n"):
            raise ValueError("missing metadata")
        meta = json.loads(line)
        if meta["version"] != 1 or meta["path"] not in ROUTES:
            raise ValueError("unsupported archive version or route")
        payload = obj.read(MAX_PAYLOAD + 1)
    if not 0 < len(payload) <= MAX_PAYLOAD or len(payload) != meta["size"]:
        raise ValueError("invalid payload length")
    if hashlib.sha256(payload).hexdigest() != meta["sha256"]:
        raise ValueError("payload checksum mismatch")
    return meta, payload


def replay(target, netrc, meta, payload):
    cmd = [
        "curl", "--disable", "--silent", "--show-error", "--fail", "--max-time", "60",
        "--output", "/dev/null", "--write-out", "%{http_code}", "--data-binary", "@-",
    ]
    if netrc:
        cmd += ["--netrc-file", str(netrc)]
    for name, values in meta["headers"].items():
        if name.lower() not in ALLOWED_HEADERS:
            continue
        for value in values:
            if "\r" in value or "\n" in value:
                raise ValueError("invalid HTTP header")
            cmd += ["--header", f"{name}: {value}"]
    result = subprocess.run(
        [*cmd, "--", target.rstrip("/") + ROUTES[meta["path"]]],
        input=payload, check=True, stdout=subprocess.PIPE,
    )
    if result.stdout not in {b"200", b"204"}:
        raise ValueError(f"unexpected ingestion response {result.stdout.decode()}")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("object", type=Path)
    cli.add_argument("--target", help="base URL for the corresponding Victoria query node")
    cli.add_argument("--netrc", type=Path, help="protected curl authentication file")
    args = cli.parse_args()
    if args.netrc and (not args.target or args.netrc.stat().st_mode & 0o077):
        cli.error("--netrc requires a target and a private file")
    if args.target:
        target = urlsplit(args.target)
        if (
            not target.hostname or target.username or target.query or target.fragment
            or target.path not in {"", "/"}
            or (
                target.scheme != "https"
                and not (target.scheme == "http" and target.hostname in {"127.0.0.1", "::1"})
            )
        ):
            cli.error("--target must be an HTTPS origin or loopback HTTP origin")
    try:
        meta, payload = read_batch(args.object)
        if args.target:
            replay(args.target, args.netrc, meta, payload)
        print(f"{'replayed' if args.target else 'verified'} {meta['path']} {len(payload)} bytes")
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as exc:
        cli.exit(1, f"replay: {exc}\n")


if __name__ == "__main__":
    main()
