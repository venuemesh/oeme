#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""tools/release/sbom.py on the tree: every pin is in the SBOM, as the tree pins it, with its
licence, and the same inputs give the same document. Every third-party component a released binary
contains is in THIRD-PARTY-NOTICES with its licence's text, and the release tarball and the node
image both carry that file beside LICENSE and NOTICE.

Usage: sbom_test.py --script PATH/sbom.py. Exits 0 when every check holds.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

# A sentence of each licence that requires its text to travel with a binary, to find the text by.
LICENCE_TEXT = {
    "BSD-2-Clause": "Redistributions in binary form must reproduce the above copyright notice",
    "MIT": "The above copyright notice and this permission notice shall be included",
}
NOTICES = ("LICENSE", "NOTICE", "THIRD-PARTY-NOTICES")


def run(script, *args, epoch="1766700000"):
    environment = dict(os.environ, SOURCE_DATE_EPOCH=epoch)
    out = subprocess.run([sys.executable, script, *args], check=True, capture_output=True,
                         text=True, env=environment)
    return out.stdout


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--script", required=True)
    args = parser.parse_args()
    failures = []

    def check(condition, what):
        if not condition:
            failures.append(what)

    with tempfile.TemporaryDirectory() as folder:
        packages = os.path.join(folder, "build-packages.tsv")
        with open(packages, "w", encoding="utf-8") as out:
            out.write("g++-14\t14.2.0-19\tamd64\nlibc6\t2.41-12\tamd64\nlibfoo\t1:2.0+b1\t\n")
        text = run(args.script, "--packages", packages, "--commit", "0" * 40)
        again = run(args.script, "--packages", packages, "--commit", "0" * 40)
        other_time = run(args.script, "--packages", packages, "--commit", "0" * 40, epoch="1766700001")

    bom = json.loads(text)
    check(text == again, "two runs on the same inputs differ")
    check(json.loads(other_time)["serialNumber"] != bom["serialNumber"],
          "the serial number does not follow the content")
    check(bom["bomFormat"] == "CycloneDX" and bom["specVersion"] == "1.5", "not CycloneDX 1.5")
    check(re.fullmatch(r"urn:uuid:[0-9a-f-]{36}", bom["serialNumber"]) is not None, "serial number")
    check(bom["metadata"]["timestamp"] == "2025-12-25T22:00:00Z",
          f"timestamp not SOURCE_DATE_EPOCH's: {bom['metadata']['timestamp']}")
    product = bom["metadata"]["component"]
    check(product["name"] == "OEME" and re.fullmatch(r"\d+\.\d+\.\d+", product["version"]),
          "the product and its version")
    check({"name": "oeme:git-commit", "value": "0" * 40} in product.get("properties", []),
          "the commit given")

    by_ref = {c["bom-ref"]: c for c in bom["components"]}
    for name in ("lz4", "tomlplusplus", "googletest"):
        component = by_ref.get(f"source:{name}")
        check(component is not None, f"{name} missing")
        if component is None:
            continue
        commit = [p["value"] for p in component["properties"] if p["name"] == "oeme:git-commit"]
        check(len(commit) == 1 and re.fullmatch(r"[0-9a-f]{40}", commit[0]) is not None,
              f"{name}: no commit")
        check(re.fullmatch(r"\d+\.\d+(\.\d+)?", component["version"]) is not None,
              f"{name}: the release is not named: {component['version']}")
        check(component["purl"].endswith("@" + commit[0]), f"{name}: the purl names another commit")
    check(by_ref.get("source:googletest", {}).get("scope") == "excluded", "GoogleTest is not test-only")
    check(by_ref.get("source:lz4", {}).get("scope") == "required", "LZ4 is not required")

    def licences(component):
        return [entry.get("license", {}).get("id") for entry in component.get("licenses", [])]

    check(licences(product) == ["Apache-2.0"], f"the product's licence: {licences(product)}")
    for name, expected in (("lz4", "BSD-2-Clause"), ("tomlplusplus", "MIT"),
                           ("googletest", "BSD-3-Clause"), ("dpdk", "BSD-3-Clause")):
        component = by_ref.get(f"source:{name}", {})
        check(licences(component) == [expected], f"{name}'s licence: {licences(component)}")

    root = Path(args.script).resolve().parents[2]
    notices_file = root / "THIRD-PARTY-NOTICES"
    check(notices_file.is_file(), "no THIRD-PARTY-NOTICES at the root")
    notices = notices_file.read_text(encoding="utf-8") if notices_file.is_file() else ""
    shipped = [c for c in bom["components"]
               if c["bom-ref"].startswith("source:") and c.get("scope") == "required"]
    check(len(shipped) >= 2, "fewer than two shipped third-party sources")
    for component in shipped:
        name = component["name"]
        url = re.sub(r"\.git$", "", component["externalReferences"][0]["url"])
        check(url in notices, f"THIRD-PARTY-NOTICES does not name {name}'s source {url}")
        check(component["version"] in notices, f"THIRD-PARTY-NOTICES does not name {name}'s release")
        commit = [p["value"] for p in component["properties"] if p["name"] == "oeme:git-commit"]
        check(bool(commit) and commit[0] in notices, f"THIRD-PARTY-NOTICES does not name {name}'s commit")
        for licence in licences(component):
            check(licence in notices, f"THIRD-PARTY-NOTICES does not name {name}'s licence {licence}")
            if licence in LICENCE_TEXT:
                check(LICENCE_TEXT[licence] in notices,
                      f"THIRD-PARTY-NOTICES does not carry the text of {name}'s licence {licence}")

    # A copy of sbom.py and the files it reads, plus one dependency of no known licence.
    with tempfile.TemporaryDirectory() as folder:
        tree = Path(folder)
        for relative in ("CMakeLists.txt", "cmake/Dependencies.cmake", "test/CMakeLists.txt",
                         "docker/Dockerfile", "deploy/node/Dockerfile", "tools/release/sbom.py"):
            (tree / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / relative, tree / relative)
        with open(tree / "cmake/Dependencies.cmake", "a", encoding="utf-8") as out:
            out.write("\n# newdep v1.0.0\nFetchContent_Declare(newdep\n"
                      "  GIT_REPOSITORY https://github.com/example/newdep.git\n"
                      "  GIT_TAG " + "a" * 40 + "\n)\n")
        refused = subprocess.run([sys.executable, str(tree / "tools/release/sbom.py"), "--commit", "0" * 40],
                                 capture_output=True, text=True,
                                 env=dict(os.environ, SOURCE_DATE_EPOCH="1766700000"))
        check(refused.returncode != 0 and "no licence known for newdep" in refused.stderr,
              f"a source without a licence is not refused: exit {refused.returncode}, {refused.stderr.strip()}")

    release = (root / "tools/release/release.sh").read_text(encoding="utf-8")
    copy = re.search(r"for notice in ([^;]+);", release)
    check(copy is not None and set(copy.group(1).split()) == set(NOTICES),
          "release.sh does not put LICENSE, NOTICE and THIRD-PARTY-NOTICES in the tarball")
    dockerfile = (root / "deploy/node/Dockerfile").read_text(encoding="utf-8")
    copy = re.search(r"^COPY ((?:\S+ )+)/usr/share/doc/oeme/$", dockerfile, re.M)
    check(copy is not None and set(copy.group(1).split()) == set(NOTICES),
          "the node image does not carry LICENSE, NOTICE and THIRD-PARTY-NOTICES in /usr/share/doc")
    ignored = (root / "deploy/node/Dockerfile.dockerignore").read_text(encoding="utf-8").split("\n")
    for notice in NOTICES:
        check(notice not in ignored, f"the image's build context leaves {notice} out")

    dpdk = by_ref.get("source:dpdk")
    check(dpdk is not None, "DPDK missing")
    if dpdk:
        check(re.fullmatch(r"[0-9a-f]{64}", dpdk["hashes"][0]["content"]) is not None, "DPDK's SHA-256")
        check(dpdk["hashes"][0]["alg"] == "SHA-256", "DPDK's hash algorithm")

    base = by_ref.get("image:base")
    check(base is not None and base["type"] == "container", "the base image missing")
    if base:
        check(re.fullmatch(r"[0-9a-f]{64}", base["hashes"][0]["content"]) is not None, "the digest")
        snapshot = [p["value"] for p in base["properties"] if p["name"] == "oeme:debian-snapshot"]
        check(len(snapshot) == 1 and re.fullmatch(r"\d{8}T\d{6}Z", snapshot[0]) is not None,
              "the Debian snapshot")

    check(by_ref.get("deb:g++-14", {}).get("purl")
          == "pkg:deb/debian/g%2B%2B-14@14.2.0-19?distro=debian-trixie&arch=amd64",
          f"g++-14's purl: {by_ref.get('deb:g++-14', {}).get('purl')}")
    check(by_ref.get("deb:libfoo", {}).get("purl") == "pkg:deb/debian/libfoo@1%3A2.0%2Bb1?distro=debian-trixie",
          f"an epoch and a plus in a version: {by_ref.get('deb:libfoo', {}).get('purl')}")
    check(by_ref.get("deb:libc6", {}).get("scope") == "excluded", "the build's packages ship")

    depends = bom["dependencies"][0]
    check(depends["ref"] == "OEME", "the dependency tree's root")
    check("source:lz4" in depends["dependsOn"] and "source:googletest" not in depends["dependsOn"],
          "what the product depends on")

    for failure in failures:
        print("FAIL", failure)
    print("sbom: %d checks failed" % len(failures) if failures else "sbom: every check holds")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
