# Copyright 2026 ABSA Group Limited
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import json
import re
import sys
import urllib.error
from pathlib import Path

from public_network import APACHE_HOSTS, open_public
from run import BUNDLE_NAME
from settings import SETTINGS
from workloads import APPS


def ready_binary(filename: str) -> bool:
    return re.search(r"-bin-hadoop\d", filename) is not None


def binary_scala(filename: str, spark_minor: str) -> str:
    explicit = re.search(r"scala-?(2\.\d+)", filename)
    if explicit:
        return explicit[1]
    return "2.11" if int(spark_minor.split(".")[0]) == 2 else "2.12"


def select_binaries(html: str, version: str, scala: str) -> list[str]:
    filenames = set(re.findall(r'href="([^"/]+)"', html))
    return sorted(
        name for name in filenames
        if name.startswith(f"spark-{version}-bin-") and name.endswith(".tgz") and ready_binary(name)
        and binary_scala(name, version.rsplit(".", 1)[0]) == scala
    )


def read_index(url: str) -> str:
    with open_public(url, timeout=SETTINGS.network_timeout, hosts=APACHE_HOSTS) as response:
        return response.read().decode("utf-8")


def discover(dist: Path) -> dict:
    archive = "https://archive.apache.org/dist/spark/"
    current = "https://downloads.apache.org/spark/"
    indexes = read_index(archive) + read_index(current)
    versions = set(re.findall(r'href="spark-(\d+\.\d+\.\d+)/"', indexes))
    directories: dict[str, tuple[str, str]] = {}
    rows = []
    bundles = sorted(path for path in dist.glob("*.jar") if BUNDLE_NAME.fullmatch(path.name))
    if not bundles:
        raise ValueError("No bundle JARs found; build/copy bundles to dist first")
    for bundle in bundles:
        minor, scala, agent = BUNDLE_NAME.fullmatch(bundle.name).groups()
        candidates = [version for version in versions if version.rsplit(".", 1)[0] == minor]
        if not candidates:
            raise ValueError(f"No published Spark patches found for {minor}")
        version = max(candidates, key=lambda value: tuple(map(int, value.split("."))))
        if version not in directories:
            directories[version] = _version_index(version, archive, current)
        base, listing = directories[version]
        binaries = select_binaries(listing, version, scala)
        if not binaries:
            print(f"Skipping Spark {version} / Scala {scala}: no Hadoop-bundled binary", file=sys.stderr, flush=True)
            continue
        for binary in binaries:
            rows.append({
                "bundle": str(bundle.resolve()), "examples": str((dist / f"examples_{scala}-{agent}.jar").resolve()),
                "spark_version": version, "scala_binary": scala, "archive": binary,
                "url": base + binary, "checksum_url": base + binary + ".sha512",
            })
    if not rows:
        raise ValueError("No Hadoop-bundled Spark distributions match the supplied bundles")
    return {"distributions": rows, "configuration_count": len(rows), "application_slots": len(rows) * len(APPS)}


def _version_index(version: str, archive: str, current: str) -> tuple[str, str]:
    base = archive + f"spark-{version}/"
    try:
        return base, read_index(base)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
    base = current + f"spark-{version}/"
    return base, read_index(base)


def main() -> None:
    parser = argparse.ArgumentParser(description="Discover latest Hadoop-bundled Spark binaries matching local bundles; no downloads.")
    parser.add_argument("--dist", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(discover(args.dist), indent=2))


if __name__ == "__main__":
    main()
