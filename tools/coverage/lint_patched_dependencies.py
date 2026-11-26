#!/usr/bin/env python3
"""Verify the narrowly scoped YAML-free Pingora patch and both consumer graphs."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
PATCH = ROOT / "third-party" / "pingora-core"
FORBIDDEN = {"serde_yaml", "unsafe-libyaml"}
LOCKFILES = [ROOT / "Cargo.lock", *sorted(ROOT.glob("**/fuzz/Cargo.lock"))]
EXPECTED_CHANGES = {"Cargo.toml", "src/server/configuration/mod.rs", "src/protocols/http/date.rs"}
METADATA_FILES = {"UPSTREAM.json", "PATCHED.json", "PATCH-NOTES.txt", "openradis.patch"}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-only", action="store_true", help="Verify vendored provenance before registry dependencies are published")
    args = parser.parse_args()
    failures = []
    upstream = json.loads((PATCH / "UPSTREAM.json").read_text())
    patched = json.loads((PATCH / "PATCHED.json").read_text())
    if set(patched) != EXPECTED_CHANGES:
        failures.append("unexpected modified upstream files")
    expected = {**upstream["upstream_files"], **patched}
    actual = {str(p.relative_to(PATCH)) for p in PATCH.rglob("*") if p.is_file()}
    if actual != set(expected) | METADATA_FILES:
        failures.append("third-party source inventory differs from provenance")
    for name, digest in expected.items():
        p = PATCH / name
        if not p.is_file() or hashlib.sha256(p.read_bytes()).hexdigest() != digest:
            failures.append(f"third-party checksum mismatch: {name}")
    for lock in LOCKFILES:
        if args.source_only and not lock.exists():
            continue
        names = {p["name"] for p in tomllib.loads(lock.read_text())["package"]}
        if names & FORBIDDEN:
            failures.append(f"{lock.relative_to(ROOT)} contains {sorted(names & FORBIDDEN)}")
    manifests = [] if args.source_only else [ROOT / "Cargo.toml", ROOT / "fuzz/Cargo.toml"]
    for manifest in manifests:
        result = subprocess.run(
            ["cargo", "metadata", "--locked", "--format-version", "1",
             "--all-features", "--manifest-path", str(manifest)],
            capture_output=True, text=True,
        )
        if result.returncode:
            failures.append(f"metadata failed for {manifest.relative_to(ROOT)}: {result.stderr.strip()}")
            continue
        packages = json.loads(result.stdout)["packages"]
        cores = [p for p in packages if p["name"] == "pingora-core"]
        if (len(cores) != 1 or cores[0]["version"] != upstream["version"]
                or Path(cores[0]["manifest_path"]).resolve() != PATCH / "Cargo.toml"):
            failures.append(f"{manifest.relative_to(ROOT)} does not use the pinned local core")
        forbidden = {p["name"] for p in packages} & FORBIDDEN
        if forbidden:
            failures.append(f"{manifest.relative_to(ROOT)} resolves forbidden parsers: {sorted(forbidden)}")
    if failures:
        print("patched dependency lint: FAILED\n" + "\n".join(failures), file=sys.stderr)
        return 1
    print("patched dependency lint: OK — upstream inventory verified; " + ("available lockfiles exclude YAML parsers; graph checks deferred" if args.source_only else "both graphs use the YAML-free core; all lockfiles exclude YAML parsers"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
