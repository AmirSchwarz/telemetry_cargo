#!/usr/bin/env python3
"""Collect declared Cargo licenses and shipped notices for one build graph."""

import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess


def cargo(arguments):
    return subprocess.check_output(["cargo", *arguments], text=True)


def graph(package, target, feature_flags):
    result = cargo([
        "tree", "--locked", "--prefix", "none", "--edges", "normal,build",
        "--format", "{p}", "-p", package,
        *(["--target", target] if target else []), *feature_flags,
    ])
    identities = set()
    for line in result.splitlines():
        # Cargo's {p} appends path and duplicate markers after name/version.
        match = re.match(r"^([A-Za-z0-9_-]+) v([A-Za-z0-9.+-]+)(?: |$)", line)
        if not match:
            raise ValueError(f"unrecognized Cargo tree package line: {line}")
        identities.add(match.groups())
    return identities


def notice_files(package):
    directory = Path(package["manifest_path"]).resolve().parent
    roots = [
        item for item in directory.iterdir()
        if re.match(r"^(LICENSE|LICENCE|COPYING|NOTICE)(?:$|[-_.])", item.name, re.IGNORECASE)
    ]
    if package.get("license_file"):
        roots.append(directory / package["license_file"])
    unique = {}
    for item in roots:
        resolved = item.resolve()
        if not resolved.is_relative_to(directory) or item.is_symlink() or not item.is_file():
            raise ValueError(f"invalid notice path for {package['name']}: {item.name}")
        if item.stat().st_size > 2 * 1024 * 1024:
            raise ValueError(f"notice exceeds 2 MiB for {package['name']}: {item.name}")
        if item.name in unique and unique[item.name] != item:
            raise ValueError(f"ambiguous notice filename for {package['name']}: {item.name}")
        unique[item.name] = item
    return sorted(unique.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", default="telemetry-server")
    parser.add_argument("--target")
    parser.add_argument("--features", action="append", default=[])
    parser.add_argument("--no-default-features", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    feature_flags = [flag for features in options.features for flag in ("--features", features)]
    if options.no_default_features:
        feature_flags.append("--no-default-features")
    packages = json.loads(cargo([
        "metadata", "--locked", "--format-version", "1", *feature_flags,
    ]))["packages"]
    identities = graph(options.package, options.target, feature_flags)
    matched = {(item["name"], item["version"]) for item in packages}
    if not identities.issubset(matched):
        raise SystemExit("Cargo metadata and resolved build graph disagree")
    inventory = []
    destinations = set()
    for item in packages:
        key = item["name"], item["version"]
        if key not in identities or item["source"] is None:
            continue
        if key in destinations:
            raise SystemExit(f"ambiguous package identity: {key}")
        destinations.add(key)
        paths = notice_files(item)
        if not (item["license"] or item["license_file"]):
            raise SystemExit(f"missing declared license for {item['name']}")
        inventory.append((item, paths))
    options.output.mkdir(mode=0o755)
    rows = []
    for item, paths in sorted(inventory, key=lambda pair: (pair[0]["name"], pair[0]["version"])):
        key = f"{item['name']}-{item['version']}"
        if paths:
            output = options.output / key
            output.mkdir()
            for path in paths:
                shutil.copyfile(path, output / path.name)
        rows.append({
            "name": item["name"], "version": item["version"], "source": item["source"],
            "declared_license": item["license"],
            "copied_notices": [f"{key}/{path.name}" for path in paths],
        })
    (options.output / "inventory.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    print(f"Collected declarations for {len(rows)} external normal/build dependencies")


if __name__ == "__main__":
    main()
