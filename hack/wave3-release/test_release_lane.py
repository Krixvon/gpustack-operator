#!/usr/bin/env python3
"""Offline contract tests for the Krixvon Wave 3 Operator release lane."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
ASSEMBLER = ROOT / "hack/wave3-release/operator-handoff.py"
WORKFLOW = ROOT / ".github/workflows/krixvon-wave3-operator-release.yml"
CONTRACT_WORKFLOW = ROOT / ".github/workflows/krixvon-wave3-release-contract.yml"
SCHEMA = ROOT / "hack/wave3-release/operator-handoff.schema.json"


def _sha(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _fixture(tmp_path: Path) -> tuple[list[str], dict[str, Path]]:
    files = {}
    for name in (
        "operatorOCIArchive",
        "installBundle",
        "installBundleSigstore",
        "openAPI",
        "generatedClient",
        "operatorChart",
        "operatorCA",
    ):
        path = tmp_path / name
        path.write_bytes((name + "\n").encode())
        files[name] = path
    output = tmp_path / "operator-handoff.json"
    args = [
        sys.executable,
        str(ASSEMBLER),
        "--exact-version", "v3.0.0",
        "--operator-commit", "a" * 40,
        "--operator-image-ref", "ghcr.io/krixvon/gpustack-operator@sha256:" + "b" * 64,
        "--namespace", "w3-batchb-release",
        "--backend-reader-url", "https://backend.example",
        "--output", str(output),
    ]
    for key, path in files.items():
        cli = {
            "operatorOCIArchive": "operator-oci-archive",
            "installBundle": "install-bundle",
            "installBundleSigstore": "install-bundle-sigstore",
            "openAPI": "openapi",
            "generatedClient": "generated-client",
            "operatorChart": "operator-chart",
            "operatorCA": "operator-ca",
        }[key]
        args.extend((f"--{cli}", str(path)))
    return args, files


def test_operator_handoff_is_exact_digest_bound_and_deterministic(tmp_path: Path) -> None:
    args, files = _fixture(tmp_path)
    subprocess.run(args, check=True)
    output = Path(args[args.index("--output") + 1])
    first = output.read_bytes()
    subprocess.run(args, check=True)
    assert output.read_bytes() == first

    handoff = json.loads(first)
    assert set(handoff) == {
        "artifactKind", "exactVersion", "files", "installBindings", "operatorCommit",
        "operatorImageRef", "schemaVersion",
    }
    assert handoff["schemaVersion"] == 1
    assert handoff["artifactKind"] == "krixvon-wave3-operator-handoff"
    assert handoff["installBindings"] == {
        "backendReaderURL": "https://backend.example",
        "caBundleSHA256": _sha(files["operatorCA"]),
        "namespace": "w3-batchb-release",
    }
    assert set(handoff["files"]) == set(files)
    for key, path in files.items():
        assert handoff["files"][key] == {"name": path.name, "sha256": _sha(path)}
    assert first.endswith(b"\n")
    assert first == json.dumps(handoff, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    schema = json.loads(SCHEMA.read_text())
    assert schema["additionalProperties"] is False
    assert set(schema["properties"]) == set(handoff)
    assert set(schema["properties"]["files"]["properties"]) == set(files)


def test_operator_handoff_rejects_noncanonical_identity(tmp_path: Path) -> None:
    args, _ = _fixture(tmp_path)
    args[args.index("--operator-commit") + 1] = "abc"
    result = subprocess.run(args, text=True, capture_output=True)
    assert result.returncode != 0
    assert "40 lowercase hex" in result.stderr

    args, _ = _fixture(tmp_path)
    args[args.index("--operator-image-ref") + 1] = "ghcr.io/krixvon/gpustack-operator:latest"
    result = subprocess.run(args, text=True, capture_output=True)
    assert result.returncode != 0
    assert "digest-pinned" in result.stderr


def test_operator_release_workflow_has_minimal_oidc_contract_and_pins() -> None:
    workflow = WORKFLOW.read_text()
    for permission in ("contents: read", "packages: write", "id-token: write"):
        assert permission in workflow
    assert "pull-requests:" not in workflow
    assert "secrets." not in workflow
    assert "github.token" in workflow
    assert "cosign sign --yes" in workflow
    assert "cosign sign-blob --yes" in workflow
    assert "--bundle" in workflow
    assert "@${OPERATOR_DIGEST}" in workflow
    assert "github.repository_owner" in workflow and "krixvon" in workflow
    assert "storage-release-openapi" in workflow and "storage-openapi.json" in workflow
    assert "storage-openapi.go" not in workflow
    assert "environment: wave3-release" in workflow
    assert "required reviewers" in workflow and "tag" in workflow and "protection" in workflow
    assert "refs/tags/wave3-storage-v" in workflow
    assert "github.sha" in workflow and "github.ref" in workflow
    assert "operator_commit:" not in workflow and "exact_version:" not in workflow
    verify_at = workflow.index("version_output=")
    publish_at = workflow.index('skopeo copy oci-archive:.dist/wave3-operator/gpustack-operator.oci.tar "docker://${OPERATOR_TAG}"')
    assert verify_at < publish_at
    for line in workflow.splitlines():
        if "uses:" in line:
            ref = line.split("@", 1)[1].split()[0]
            assert len(ref) == 40 and all(ch in "0123456789abcdef" for ch in ref)


def test_release_contract_ci_runs_both_offline_gates_with_read_only_permissions() -> None:
    workflow = CONTRACT_WORKFLOW.read_text()
    assert "pull_request:" in workflow and "push:" in workflow
    assert "contents: read" in workflow
    assert "packages:" not in workflow and "id-token:" not in workflow
    for path in (
        ".github/workflows/krixvon-wave3-operator-release.yml",
        ".github/workflows/krixvon-wave3-release-contract.yml",
        "hack/wave3-release/**",
        "hack/storage-release-openapi/**",
    ):
        assert path in workflow
    assert "python -m pytest -q hack/wave3-release/test_release_lane.py" in workflow
    assert "go test ./hack/storage-release-openapi" in workflow
    for line in workflow.splitlines():
        if "uses:" in line:
            ref = line.split("@", 1)[1].split()[0]
            assert len(ref) == 40 and all(ch in "0123456789abcdef" for ch in ref)
