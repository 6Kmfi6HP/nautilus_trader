#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path
from typing import Any

import tomllib

SHA_RE = re.compile(r"^[0-9a-f]{40}$")
WHEEL_RE = re.compile(
    r"^nautilus_trader-(?P<version>[^-]+)-(?P<abi>cp312)-cp312-"
    r"(?P<platform>manylinux_2_36_x86_64)\.whl$"
)


def _require_sha(value: str, field: str) -> None:
    if SHA_RE.fullmatch(value) is None:
        raise ValueError(f"{field} must be a full lowercase commit SHA")


def plan_release(
    *, source_sha: str, develop_sha: str, base_version: str, serial: int
) -> dict[str, str]:
    _require_sha(source_sha, "source_sha")
    _require_sha(develop_sha, "develop_sha")
    if source_sha != develop_sha:
        raise ValueError("source_sha must equal the current develop tip")
    if serial < 1:
        raise ValueError("serial must be a positive integer")
    if "+" in base_version:
        raise ValueError("develop project version must not contain a local segment")
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)+(?:a|b|rc)?[0-9]*", base_version) is None:
        raise ValueError("develop project version is not a supported PEP 440 base version")
    return {
        "source_commit_sha": source_sha,
        "version": f"{base_version}+polysignal.{serial}",
        "release_tag": f"polysignal-{base_version}.{serial}",
    }


def create_manifest(
    *,
    wheel: Path,
    source_sha: str,
    upstream_base_sha: str,
    version: str,
    release_tag: str,
    repository: str,
    workflow_identity: str,
) -> dict[str, Any]:
    _require_sha(source_sha, "source_sha")
    _require_sha(upstream_base_sha, "upstream_base_sha")
    match = WHEEL_RE.fullmatch(wheel.name)
    if match is None:
        raise ValueError("wheel must be the CPython 3.12 manylinux_2_36_x86_64 artifact")
    if match.group("version") != version:
        raise ValueError("wheel version does not match release version")
    return {
        "schema_version": 1,
        "repository": repository,
        "release_tag": release_tag,
        "release_url": f"https://github.com/{repository}/releases/tag/{release_tag}",
        "version": version,
        "source_commit_sha": source_sha,
        "upstream_base_sha": upstream_base_sha,
        "wheel_filename": wheel.name,
        "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
        "python_abi": match.group("abi"),
        "platform": match.group("platform"),
        "workflow_identity": workflow_identity,
    }


def _git(*args: str) -> str:
    result = subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def _write_github_output(path: Path, values: dict[str, str]) -> None:
    with path.open("a", encoding="utf-8") as output:
        for key, value in values.items():
            output.write(f"{key}={value}\n")


def _plan_command(args: argparse.Namespace) -> None:
    develop_sha = _git("rev-parse", args.develop_ref)
    project = tomllib.loads(Path(args.pyproject).read_text(encoding="utf-8"))
    plan = plan_release(
        source_sha=args.source_sha,
        develop_sha=develop_sha,
        base_version=project["project"]["version"],
        serial=args.serial,
    )
    if args.github_output:
        _write_github_output(Path(args.github_output), plan)
    print(json.dumps(plan, sort_keys=True))


def _manifest_command(args: argparse.Namespace) -> None:
    manifest = create_manifest(
        wheel=Path(args.wheel),
        source_sha=args.source_sha,
        upstream_base_sha=args.upstream_base_sha,
        version=args.version,
        release_tag=args.release_tag,
        repository=args.repository,
        workflow_identity=args.workflow_identity,
    )
    output = Path(args.output)
    output.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(required=True)

    plan_parser = subparsers.add_parser("plan")
    plan_parser.add_argument("--source-sha", required=True)
    plan_parser.add_argument("--develop-ref", default="origin/develop")
    plan_parser.add_argument("--serial", required=True, type=int)
    plan_parser.add_argument("--pyproject", default="python/pyproject.toml")
    plan_parser.add_argument("--github-output")
    plan_parser.set_defaults(handler=_plan_command)

    manifest_parser = subparsers.add_parser("manifest")
    manifest_parser.add_argument("--wheel", required=True)
    manifest_parser.add_argument("--source-sha", required=True)
    manifest_parser.add_argument("--upstream-base-sha", required=True)
    manifest_parser.add_argument("--version", required=True)
    manifest_parser.add_argument("--release-tag", required=True)
    manifest_parser.add_argument("--repository", required=True)
    manifest_parser.add_argument("--workflow-identity", required=True)
    manifest_parser.add_argument("--output", required=True)
    manifest_parser.set_defaults(handler=_manifest_command)

    args = parser.parse_args()
    try:
        args.handler(args)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
