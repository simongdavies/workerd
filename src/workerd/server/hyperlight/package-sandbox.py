#!/usr/bin/env python3

import argparse
import hashlib
import json
import os
import pathlib
from typing import Any

PACKAGE_SCHEMA = "workerd-sandbox-manifest/v1"
CORPUS_SCHEMA = "workerd-sandbox-corpus/v1"
MAP_SCHEMA = "workerd-sandbox-target-map/v1"


def local_path(value: str) -> pathlib.Path:
    if os.name == "posix" and len(value) > 2 and value[1] == ":":
        return pathlib.Path("/mnt") / value[0].lower() / value[2:].lstrip("/\\")
    return pathlib.Path(value)


def repository_head(workerd_root: pathlib.Path) -> str:
    dot_git = workerd_root / ".git"
    if dot_git.is_file():
        prefix = "gitdir: "
        declaration = dot_git.read_text().strip()
        if not declaration.startswith(prefix):
            raise RuntimeError("invalid .git worktree pointer")
        git_dir = local_path(declaration[len(prefix) :])
    else:
        git_dir = dot_git

    head = (git_dir / "HEAD").read_text().strip()
    if not head.startswith("ref: "):
        return head

    reference = head[len("ref: ") :]
    commondir_file = git_dir / "commondir"
    common_dir = (
        (git_dir / commondir_file.read_text().strip()).resolve()
        if commondir_file.is_file()
        else git_dir
    )
    for candidate in [git_dir / reference, common_dir / reference]:
        if candidate.is_file():
            return candidate.read_text().strip()
    packed_refs = common_dir / "packed-refs"
    if packed_refs.is_file():
        for line in packed_refs.read_text().splitlines():
            if " " in line:
                commit, ref_name = line.split(" ", 1)
                if ref_name == reference:
                    return commit
    raise RuntimeError(f"cannot resolve repository HEAD reference {reference}")


def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def pin(path: pathlib.Path) -> dict[str, Any]:
    return {
        "path": str(path.resolve()),
        "bytes": path.stat().st_size,
        "sha256": sha256(path),
    }


def compact_json(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"


def bundle(
    path: pathlib.Path, worker_version: str, modules: list[dict[str, str]]
) -> None:
    path.write_bytes(
        compact_json(
            {
                "protocol_version": 1,
                "worker_version": worker_version,
                "compatibility_date": "2025-12-31",
                "compatibility_flags": [],
                "main_module": "worker.js",
                "modules": modules,
            }
        )
    )


def write_json(path: pathlib.Path, value: Any) -> None:
    path.write_bytes(compact_json(value))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--kernel", type=pathlib.Path, required=True)
    parser.add_argument("--executor", type=pathlib.Path, required=True)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--expected-head", required=True)
    parser.add_argument("--worktree-patch", type=pathlib.Path, required=True)
    args = parser.parse_args()

    workerd_root = pathlib.Path(__file__).resolve().parents[4]
    source_root = workerd_root / "src/workerd/server/sandbox-executor"
    head = repository_head(workerd_root)
    if head != args.expected_head:
        raise SystemExit(f"Workerd HEAD is {head}, expected {args.expected_head}")
    worktree_patch = args.worktree_patch.resolve()
    if not worktree_patch.is_file():
        raise SystemExit(f"worktree patch does not exist: {worktree_patch}")

    args.kernel = args.kernel.resolve()
    args.executor = args.executor.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    bundles = output / "bundles"
    bundles.mkdir(exist_ok=True)

    specifications = [
        (
            "helloworld_esm.json",
            "helloworld-v1",
            [
                {
                    "name": "worker.js",
                    "type": "esModule",
                    "source": (source_root / "helloworld-worker.js").read_text(),
                }
            ],
            "acceptance-hello-1",
            "GET",
            "https://example.test/",
            [],
            {
                "status": 200,
                "body_base64": "SGVsbG8gV29ybGQK",
            },
        ),
        (
            "web-streams.json",
            "web-streams-v1",
            [
                {
                    "name": "worker.js",
                    "type": "esModule",
                    "source": (source_root / "web-streams-worker.js").read_text(),
                },
                {
                    "name": "streams-util",
                    "type": "esModule",
                    "source": (source_root / "streams-util.js").read_text(),
                },
            ],
            "acceptance-streams-1",
            "GET",
            "https://example.test/sync",
            [],
            {
                "status": 200,
                "body_nonempty": True,
                "body_has_no_ascii_lowercase": True,
            },
        ),
        (
            "api-smoke.json",
            "wintertc-smoke-v1",
            [
                {
                    "name": "worker.js",
                    "type": "esModule",
                    "source": (source_root / "wintertc-smoke.js").read_text(),
                }
            ],
            "acceptance-smoke-1",
            "POST",
            "https://example.test/wintertc-smoke",
            [{"name": "x-smoke", "value": "yes"}],
            {
                "status": 200,
                "json": {
                    "url": True,
                    "urlPattern": True,
                    "request": True,
                    "response": True,
                    "headers": True,
                    "formData": True,
                    "blob": True,
                    "textCodec": True,
                    "cryptoDigest": True,
                    "cryptoRandom": True,
                    "readableStream": True,
                    "transformStream": True,
                    "compression": True,
                    "performance": True,
                    "webAssembly": "blocked by executor embedder policy",
                },
            },
        ),
    ]

    targets = []
    mapped_targets = []
    for index, specification in enumerate(specifications):
        filename, worker_version, modules, request_id, method, url, headers, expect = (
            specification
        )
        bundle_path = bundles / filename
        bundle(bundle_path, worker_version, modules)
        target = f"workerd-bundle://{worker_version}"
        targets.append(
            {
                "target": target,
                "bundle": {
                    **pin(bundle_path),
                    "worker_version": worker_version,
                },
                "init": {
                    "operation": "init",
                    "bundle_ref": target,
                },
                "fetch": {
                    "operation": "fetch",
                    "protocol_version": 1,
                    "request_id": request_id,
                    "method": method,
                    "url": url,
                    "headers": headers,
                    "body_base64": "",
                },
                "expect": expect,
            }
        )
        mapped_targets.append(
            {
                "target": target,
                "disposition": "admitted-sandbox-executor",
                "manifest": "manifest.json",
                "corpus_index": index,
                "worker_version": worker_version,
            }
        )

    manifest = {
        "schema": PACKAGE_SCHEMA,
        "kernel": pin(args.kernel),
        "image": {
            **pin(args.executor),
            "mode": "direct-elf",
        },
        "executable": {
            **pin(args.executor),
            "guest_path": "/bin/workerd-executor",
        },
        "workerd": {
            "source_path": str(workerd_root),
            "head": head,
            "worktree_patch_path": str(worktree_patch),
            "worktree_patch_sha256": sha256(worktree_patch),
            "dirty": worktree_patch.stat().st_size > 0,
        },
        "package_generator": {
            "path": str(pathlib.Path(__file__).resolve()),
            "sha256": sha256(pathlib.Path(__file__).resolve()),
        },
        "protocol": {
            "package_version": 1,
            "request_version": 1,
            "startup": "init",
            "request": "fetch",
        },
        "scratch_mib": 344,
        "request_timeout_seconds": 10,
        "init_timeout_seconds": 90,
    }
    corpus = {
        "schema": CORPUS_SCHEMA,
        "manifest": "manifest.json",
        "target_count": len(targets),
        "targets": targets,
    }
    target_map = {
        "schema": MAP_SCHEMA,
        "target_count": len(targets),
        "admitted_count": len(targets),
        "blocked_count": 0,
        "inapplicable_host_only_count": 0,
        "manifest": "manifest.json",
        "corpus": "corpus.json",
        "placement_modes": [
            "vm-per-request",
            "vm-per-application",
            "vm-per-worker-isolate",
        ],
        "targets": mapped_targets,
    }
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": MAP_SCHEMA,
        "title": "Workerd sandbox target map",
        "type": "object",
        "required": [
            "schema",
            "target_count",
            "admitted_count",
            "blocked_count",
            "inapplicable_host_only_count",
            "manifest",
            "corpus",
            "placement_modes",
            "targets",
        ],
        "properties": {
            "schema": {"const": MAP_SCHEMA},
            "target_count": {"const": len(targets)},
            "admitted_count": {"const": len(targets)},
            "blocked_count": {"const": 0},
            "inapplicable_host_only_count": {"const": 0},
            "manifest": {"type": "string", "minLength": 1},
            "corpus": {"type": "string", "minLength": 1},
            "placement_modes": {
                "type": "array",
                "items": {
                    "enum": [
                        "vm-per-request",
                        "vm-per-application",
                        "vm-per-worker-isolate",
                    ]
                },
                "minItems": 3,
                "uniqueItems": True,
            },
            "targets": {
                "type": "array",
                "minItems": len(targets),
                "maxItems": len(targets),
            },
        },
        "additionalProperties": False,
    }

    write_json(output / "manifest.json", manifest)
    write_json(output / "corpus.json", corpus)
    write_json(output / "full-corpus-target-map.json", target_map)
    write_json(output / "schema.json", schema)


if __name__ == "__main__":
    main()
