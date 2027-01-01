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
import os
import re
import subprocess  # nosec B404
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from cache_paths import cache_path
from capacity import execution_workers
from settings import SETTINGS
from terminal import path_link


def version(value: str) -> tuple[int, int]:
    if not re.fullmatch(r"\d+\.\d+", value):
        raise ValueError(f"Expected a major.minor version, got {value!r}")
    major, minor = value.split(".")
    return int(major), int(minor)


def select_versions(selector: str, available: set[str]) -> set[str]:
    if not selector.strip():
        return available.copy()
    selected: set[str] = set()
    for item in selector.split(","):
        bounds = [part.strip() for part in item.strip().split("-")]
        if len(bounds) == 1:
            version(bounds[0])
            if bounds[0] not in available:
                raise ValueError(f"Unsupported version {bounds[0]!r}; available: {', '.join(sorted(available, key=version))}")
            selected.add(bounds[0])
        elif len(bounds) == 2:
            start, end = map(version, bounds)
            if start > end:
                raise ValueError(f"Reversed version range: {item!r}")
            matches = {value for value in available if start <= version(value) <= end}
            if not matches:
                raise ValueError(f"No supported versions in range {item!r}")
            selected.update(matches)
        else:
            raise ValueError(f"Invalid version selector: {item!r}")
    return selected


def select_distributions(rows: list[dict], spark_selector: str, scala_selector: str) -> list[dict]:
    sparks = select_versions(spark_selector, {row["spark_version"].rsplit(".", 1)[0] for row in rows})
    scalas = select_versions(scala_selector, {row["scala_binary"] for row in rows})
    selected = [
        row for row in rows
        if row["spark_version"].rsplit(".", 1)[0] in sparks and row["scala_binary"] in scalas
    ]
    if not selected:
        raise ValueError("No supplied bundle/distribution matches the selected Spark and Scala versions")
    return selected


def main() -> int:
    from bootstrap import prepare

    parser = argparse.ArgumentParser(description="Prepare cached runtimes and run the real-Spark matrix.")
    parser.add_argument("action", choices=("init", "run"))
    parser.add_argument("--cache", type=Path, default=cache_path())
    parser.add_argument("--spark", default=os.environ.get("SPARK", ""))
    parser.add_argument("--scala", default=os.environ.get("SCALA", ""))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[2]
    config = prepare(repo / "dist", args.cache.expanduser().resolve(), args.spark, args.scala)
    gap = "\n" if sys.stdout.isatty() else ""  # on a terminal, set the paths apart from the progress displays
    print(f"{gap}Runnable configuration: {path_link(config)}", flush=True)
    if args.action == "init":
        return 0
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = args.output or repo / "dist/e2e-test-results" / f"matrix-{stamp}-{uuid.uuid4().hex[:8]}"
    workers, host, reason = execution_workers(SETTINGS.execution_max_parallelism)
    print(f"Test evidence location: {path_link(output)}", flush=True)
    print(f"Host capacity detected: {host}", flush=True)
    print(f"Test parallelism level: {workers} ({reason}){gap}", flush=True)
    return subprocess.call([  # nosec B603
        sys.executable, str(repo / "dev/e2e/run.py"), "run", "--workers", str(workers),
        "--config", str(config), "--output", str(output),
    ])


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError) as error:
        print(f"e2e: {error}", file=sys.stderr)
        sys.exit(2)
