#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""A CycloneDX 1.5 SBOM of a release, from the pins in the tree.

    tools/release/sbom.py [--packages build-packages.tsv] [--commit SHA] [--output FILE]

What it lists, each as the tree pins it:
  - the third-party sources CMake fetches (FetchContent_Declare: the repository and the commit;
    the release named in the comment above it), GoogleTest as a test-only component;
  - DPDK, the release archive and its SHA-256 from docker/Dockerfile (the benchmark's and the DPDK
    link's; the node image does not link it);
  - the base image, by its digest, from deploy/node/Dockerfile;
  - the Debian snapshot the apt packages come from (DEBIAN_SNAPSHOT), and, given --packages (the
    `build-packages.tsv` of the Dockerfile's `symbols` stage: package, version, architecture), every
    Debian package of the build with its exact version.

Each third-party source carries its licence (an SPDX id, from LICENSES below), and the product its
own. A fetched source this script has no licence for stops it: a new dependency is added here and
to THIRD-PARTY-NOTICES together.

The output is the same for the same tree and inputs: the timestamp is SOURCE_DATE_EPOCH's (the
commit's time when it is unset and git is there), and the serial number is derived from the content.
Nothing is fetched.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]

# As upstream LICENSE states at the pinned commit, for what is built: LZ4's lib/ (not its GPL
# programs), DPDK's core libraries and drivers (not its GPL kernel modules).
LICENSES = {
    "lz4": "BSD-2-Clause",
    "tomlplusplus": "MIT",
    "googletest": "BSD-3-Clause",
    "dpdk": "BSD-3-Clause",
}


def licence(name: str) -> list[dict]:
    if name not in LICENSES:
        sys.exit(f"sbom.py: no licence known for {name}: add it to LICENSES and to THIRD-PARTY-NOTICES")
    return [{"license": {"id": LICENSES[name]}}]


def read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def project_version() -> str:
    match = re.search(r"project\(\s*oeme\b[^)]*?\bVERSION\s+([0-9][0-9.]*)", read("CMakeLists.txt"), re.S)
    if not match:
        sys.exit("sbom.py: no project VERSION in CMakeLists.txt")
    return match.group(1)


def git(*args: str) -> str | None:
    try:
        return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True,
                              text=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def fetched_sources() -> list[dict]:
    """Every FetchContent_Declare of the tree, with the release its comment names."""
    out = []
    for relative in ("cmake/Dependencies.cmake", "test/CMakeLists.txt"):
        text = read(relative)
        for match in re.finditer(r"FetchContent_Declare\(\s*(\w+)(.*?)\)", text, re.S):
            name, body = match.group(1), match.group(2)
            repository = re.search(r"GIT_REPOSITORY\s+(\S+)", body)
            tag = re.search(r"GIT_TAG\s+(\S+)", body)
            if not repository or not tag:
                sys.exit(f"sbom.py: {relative}: {name} is not pinned by GIT_REPOSITORY and GIT_TAG")
            if not re.fullmatch(r"[0-9a-f]{40}", tag.group(1)):
                sys.exit(f"sbom.py: {relative}: {name}'s GIT_TAG is not a commit: {tag.group(1)}")
            # The release the comments before it name ("LZ4 v1.10.0", "GoogleTest v1.18.0").
            before = text[: match.start()].splitlines()[-25:]
            comments = " ".join(line for line in before if line.lstrip().startswith("#"))
            release = re.findall(r"\bv(\d+\.\d+(?:\.\d+)?)\b", comments)
            out.append({
                "name": name,
                "repository": repository.group(1),
                "commit": tag.group(1),
                "version": release[-1] if release else tag.group(1),
                "test_only": relative.startswith("test/"),
                "file": relative,
            })
    return out


def dpdk() -> dict | None:
    match = re.search(r"ADD\s+--checksum=sha256:([0-9a-f]{64})\s+\\?\s*(\S*dpdk-([0-9.]+)\.tar\.\w+)",
                      read("docker/Dockerfile"))
    if not match:
        return None
    return {"sha256": match.group(1), "url": match.group(2), "version": match.group(3)}


def base_image() -> dict:
    match = re.search(r"ARG DEBIAN=([\w./-]+):([\w.-]+)@sha256:([0-9a-f]{64})", read("deploy/node/Dockerfile"))
    if not match:
        sys.exit("sbom.py: deploy/node/Dockerfile names no base image by digest (ARG DEBIAN=...@sha256:...)")
    return {"name": match.group(1), "tag": match.group(2), "digest": match.group(3)}


def debian_snapshot() -> str | None:
    match = re.search(r"ARG DEBIAN_SNAPSHOT=(\S*)", read("deploy/node/Dockerfile"))
    return match.group(1) if match and match.group(1) else None


def packages(path: Path) -> list[tuple[str, str, str]]:
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split("\t")
        if len(fields) >= 2 and fields[0]:
            out.append((fields[0], fields[1], fields[2] if len(fields) > 2 else ""))
    return sorted(out)


def timestamp(commit: str | None) -> str:
    epoch = os.environ.get("SOURCE_DATE_EPOCH")
    if epoch is None and commit:
        epoch = git("log", "-1", "--format=%ct", commit)
    moment = datetime.datetime.fromtimestamp(int(epoch), datetime.timezone.utc) if epoch else \
        datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def build(args: argparse.Namespace) -> dict:
    version = project_version()
    commit = args.commit or git("rev-parse", "HEAD")
    image = base_image()
    snapshot = debian_snapshot()

    components = []
    for source in fetched_sources():
        owner_repo = re.sub(r"^https://github\.com/|\.git$", "", source["repository"])
        component = {
            "type": "library",
            "bom-ref": f"source:{source['name']}",
            "name": source["name"],
            "version": source["version"],
            "scope": "excluded" if source["test_only"] else "required",
            "licenses": licence(source["name"]),
            "externalReferences": [{"type": "vcs", "url": source["repository"]}],
            "properties": [
                {"name": "oeme:git-commit", "value": source["commit"]},
                {"name": "oeme:pinned-in", "value": source["file"]},
            ],
        }
        if source["repository"].startswith("https://github.com/"):
            component["purl"] = f"pkg:github/{owner_repo}@{source['commit']}"
        components.append(component)

    archive = dpdk()
    if archive:
        components.append({
            "type": "library",
            "bom-ref": "source:dpdk",
            "name": "dpdk",
            "version": archive["version"],
            "scope": "optional",
            "licenses": licence("dpdk"),
            "hashes": [{"alg": "SHA-256", "content": archive["sha256"]}],
            "purl": f"pkg:generic/dpdk@{archive['version']}?download_url={archive['url']}",
            "externalReferences": [{"type": "distribution", "url": archive["url"]}],
            "properties": [
                {"name": "oeme:pinned-in", "value": "docker/Dockerfile"},
                {"name": "oeme:used-by", "value": "oeme_bench and the replication link over DPDK, with OEME_DPDK=ON; not the node image"},
            ],
        })

    base = {
        "type": "container",
        "bom-ref": "image:base",
        "name": image["name"],
        "version": image["tag"],
        "hashes": [{"alg": "SHA-256", "content": image["digest"]}],
        "purl": f"pkg:docker/{image['name']}@sha256%3A{image['digest']}?tag={image['tag']}",
        "properties": [{"name": "oeme:pinned-in", "value": "deploy/node/Dockerfile, docker/Dockerfile"}],
    }
    if snapshot:
        base["properties"].append({"name": "oeme:debian-snapshot", "value": snapshot})
        base["externalReferences"] = [{
            "type": "distribution",
            "url": f"http://snapshot.debian.org/archive/debian/{snapshot}/",
        }]
    components.append(base)

    if args.packages:
        for name, package_version, architecture in packages(Path(args.packages)):
            qualifiers = "distro=debian-trixie" + (f"&arch={architecture}" if architecture else "")
            components.append({
                "type": "library",
                "bom-ref": f"deb:{name}",
                "name": name,
                "version": package_version,
                "scope": "excluded",
                "purl": f"pkg:deb/debian/{quote(name, safe='.-_~')}@{quote(package_version, safe='.-_~')}?{qualifiers}",
                "properties": [{"name": "oeme:role", "value": "build toolchain (the image's build stage)"}],
            })

    product = {
        "type": "application",
        "bom-ref": "OEME",
        "name": "OEME",
        "version": version,
        "licenses": [{"license": {"id": "Apache-2.0"}}],
    }
    if commit:
        product["properties"] = [{"name": "oeme:git-commit", "value": commit}]

    bom = {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "metadata": {
            "timestamp": timestamp(commit),
            "tools": {"components": [{"type": "application", "name": "tools/release/sbom.py"}]},
            "component": product,
        },
        "components": components,
        "dependencies": [
            {"ref": "OEME", "dependsOn": [c["bom-ref"] for c in components if c.get("scope") != "excluded"]},
        ],
    }
    # Derived from the content, so the same inputs give the same document.
    digest = hashlib.sha256(json.dumps(bom, sort_keys=True).encode()).hexdigest()
    bom["serialNumber"] = "urn:uuid:" + str(uuid.uuid5(uuid.NAMESPACE_URL, "oeme-sbom:" + digest))
    return bom


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--packages", help="build-packages.tsv from the Dockerfile's symbols stage")
    parser.add_argument("--commit", help="the release's commit (default: git rev-parse HEAD)")
    parser.add_argument("--output", help="the file to write (default: standard output)")
    args = parser.parse_args()
    text = json.dumps(build(args), indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
