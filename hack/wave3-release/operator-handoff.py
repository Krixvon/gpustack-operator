#!/usr/bin/env python3
"""Create the canonical, unsigned manifest placed in the signed Operator handoff."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile


COMMIT = re.compile(r"[0-9a-f]{40}\Z")
DIGEST_REF = re.compile(r"[^\s@]+@sha256:[0-9a-f]{64}\Z")
VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,127}\Z")
FILES = {
    "operatorOCIArchive": "operator_oci_archive",
    "installBundle": "install_bundle",
    "installBundleSigstore": "install_bundle_sigstore",
    "openAPI": "openapi",
    "generatedClient": "generated_client",
    "operatorChart": "operator_chart",
    "operatorCA": "operator_ca",
}


def sha256_file(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"release artifact must be a regular non-symlink file: {path}")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def write_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o644)
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--exact-version", required=True)
    parser.add_argument("--operator-commit", required=True)
    parser.add_argument("--operator-image-ref", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--backend-reader-url", required=True)
    parser.add_argument("--output", required=True)
    for option in FILES.values():
        parser.add_argument("--" + option.replace("_", "-"), required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not VERSION.fullmatch(args.exact_version):
        raise ValueError("exact-version is not canonical")
    if not COMMIT.fullmatch(args.operator_commit):
        raise ValueError("operator-commit must be exact 40 lowercase hex")
    if not DIGEST_REF.fullmatch(args.operator_image_ref):
        raise ValueError("operator-image-ref must be digest-pinned")
    if not re.fullmatch(r"w3-batchb-[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", args.namespace):
        raise ValueError("namespace must be a canonical task-local w3-batchb-* name")
    if not re.fullmatch(r"https://[^/?#\s]+(?::[0-9]{1,5})?", args.backend_reader_url):
        raise ValueError("backend-reader-url must be an HTTPS origin")

    output = Path(args.output).resolve()
    entries: dict[str, dict[str, str]] = {}
    seen_names: set[str] = set()
    for key, attribute in FILES.items():
        supplied = Path(getattr(args, attribute))
        digest = sha256_file(supplied)
        path = supplied.resolve()
        if path == output:
            raise ValueError("output must not overwrite a release artifact")
        if path.name in seen_names:
            raise ValueError("release artifact basenames must be unique")
        seen_names.add(path.name)
        entries[key] = {"name": path.name, "sha256": digest}

    handoff = {
        "artifactKind": "krixvon-wave3-operator-handoff",
        "exactVersion": args.exact_version,
        "files": entries,
        "installBindings": {
            "backendReaderURL": args.backend_reader_url,
            "caBundleSHA256": entries["operatorCA"]["sha256"],
            "namespace": args.namespace,
        },
        "operatorCommit": args.operator_commit,
        "operatorImageRef": args.operator_image_ref,
        "schemaVersion": 1,
    }
    encoded = json.dumps(handoff, sort_keys=True, separators=(",", ":")).encode("ascii") + b"\n"
    write_atomic(output, encoded)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except ValueError as exc:
        raise SystemExit(f"operator-handoff: {exc}")
