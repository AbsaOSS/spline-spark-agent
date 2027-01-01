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

"""Provision selected verified, ready-to-use Spark and Java runtimes."""

import argparse
import concurrent.futures
import contextlib
import fcntl
import hashlib
import json
import os
import platform
import re
import shutil
import sys
import tarfile
import threading
import time
from collections.abc import Callable
from pathlib import Path, PurePosixPath

from cache_paths import cache_path
from capacity import provisioning_workers
from discover import BUNDLE_NAME, discover, ready_binary
from public_network import APACHE_HOSTS, open_public, validate_public_url
from rich.console import Console
from rich.markup import escape
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeRemainingColumn,
)
from sdkman import JAVA_VERSIONS, prepare_java
from settings import SETTINGS

HERE = Path(__file__).resolve().parent
NETWORK_TIMEOUT = SETTINGS.network_timeout
DOWNLOAD_TIMEOUT = SETTINGS.download_timeout
PARTIAL_SUFFIX = ".partial"
# Spark 2.2/2.3 ship snappy-java 1.1.2.6, which has no macOS aarch64 native library (#963)
APPLE_SILICON_UNSUPPORTED_SPARK = frozenset({"2.2", "2.3"})


def digest_file(path: Path, algorithm: str) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm).hexdigest()


def java_major_for_spark(version: str) -> int:
    major, minor = map(int, version.split(".")[:2])
    if major == 2:
        return 8
    return 11 if (major, minor) <= (3, 2) else 17


def exclude_unsupported_on_host(rows: list[dict]) -> list[dict]:
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        return rows
    supported = []
    for row in rows:
        if row["spark_version"].rsplit(".", 1)[0] not in APPLE_SILICON_UNSUPPORTED_SPARK:
            supported.append(row)
            continue
        print(
            f"Skipping Spark {row['spark_version']} / Scala {row['scala_binary']} ({row['archive']}): "
            "its Snappy has no Apple silicon native library (#963)",
            file=sys.stderr, flush=True,
        )
    if not supported:
        raise ValueError("Selected Spark versions are not supported on Apple silicon (#963); see dev/e2e/README.md")
    return supported


def atomic_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + PARTIAL_SUFFIX)
    partial.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    partial.replace(path)


def read_public(url: str) -> bytes:
    with open_public(url, timeout=NETWORK_TIMEOUT, hosts=APACHE_HOSTS) as response:
        return response.read(4 * 1024 * 1024)


def checksum(text: str, algorithm: str) -> str:
    length = hashlib.new(algorithm).digest_size * 2
    label, separator, value = text.strip().partition(":")
    if separator:
        text = "".join(value.split())
        if not label or "\r" in label or "\n" in label or not re.fullmatch(rf"[a-fA-F0-9]{{{length}}}", text):
            raise ValueError(f"Expected exactly one {algorithm} checksum")
        return text.lower()
    matches = re.findall(rf"(?<![a-fA-F0-9])[a-fA-F0-9]{{{length}}}(?![a-fA-F0-9])", text)
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one {algorithm} checksum")
    return matches[0].lower()


def extract_archive(archive: Path, destination: Path) -> Path:
    """Extract one tar root, never writing through archive-supplied links."""
    destination.mkdir(parents=True, exist_ok=False)
    try:
        with tarfile.open(archive, "r:*") as source:
            names = _archive_members(source)
            root = _archive_root(names, destination)
            _extract_files(source, names, destination)
            _extract_hard_links(names, destination, root)
            _extract_symlinks(names, destination, root)
            return root
    except BaseException:
        shutil.rmtree(destination)
        raise


def tree_inventory(root: Path) -> dict:
    if root.is_symlink():
        raise ValueError("Cached runtime root must not be a symlink")
    inventory = {}
    for path in sorted(root.rglob("*")):
        relative = str(path.relative_to(root))
        if path.is_symlink():
            if not path.resolve().is_relative_to(root.resolve()):
                raise ValueError("Cached runtime contains an escaping link")
            inventory[relative] = {"link": os.readlink(path)}
        elif path.is_file():
            inventory[relative] = {"sha256": digest_file(path, "sha256"), "mode": path.stat().st_mode & 0o777}
    return inventory


class Cache:
    def __init__(self, root: Path) -> None:
        """Load runtime provenance and initialize per-artifact cache locks."""
        self.root = root
        self.path = root / "manifest.json"
        self.manifest = json.loads(self.path.read_text(encoding="utf-8")) if self.path.is_file() else {}
        self.manifest.setdefault("downloads", {})
        self.manifest.setdefault("trees", {})
        self.manifest.setdefault("runtimes", {})
        self._manifest_lock = threading.RLock()
        self._download_locks: dict[str, threading.Lock] = {}
        self._download_locks_guard = threading.Lock()
        self._tree_locks: dict[str, threading.Lock] = {}
        self._tree_locks_guard = threading.Lock()

    def save(self) -> None:
        with self._manifest_lock:
            atomic_json(self.path, self.manifest)

    def inventory(self, dist: Path) -> list[dict]:
        bundles = sorted(str(path.resolve()) for path in dist.glob("*.jar") if BUNDLE_NAME.fullmatch(path.name))
        artifacts = {}
        for value in bundles:
            bundle = Path(value)
            _, scala, agent = BUNDLE_NAME.fullmatch(bundle.name).groups()
            examples = dist / f"examples_{scala}-{agent}.jar"
            for artifact in (bundle, examples):
                artifacts[str(artifact)] = digest_file(artifact, "sha256") if artifact.is_file() else None
        identity = hashlib.sha256(json.dumps(
            {"dist": str(dist), "artifacts": artifacts}, sort_keys=True,
        ).encode()).hexdigest()[:20]
        path = self.root / "inventories" / f"{identity}.json"
        if path.is_file():
            inventory = json.loads(path.read_text(encoding="utf-8"))
            if inventory.get("artifacts") != artifacts:
                raise ValueError(f"Supplied bundle/examples identities changed; explicitly remove frozen inventory to rediscover: {path}")
        else:
            print("Discovering latest Spark patches and official binary variants...", flush=True)
            inventory = discover(dist)
            inventory["dist"] = str(dist)
            inventory["artifacts"] = artifacts
            atomic_json(path, inventory)
        return [row for row in inventory["distributions"] if ready_binary(row["archive"])]

    def download(
        self,
        url: str,
        expected: str,
        checksum_url: str,
        report_progress: Callable[[int, int | None], None],
    ) -> Path:
        algorithm = "sha512"
        expected = checksum(expected, algorithm)
        parsed = validate_public_url(url, APACHE_HOSTS)
        filename = Path(parsed.path).name
        path = self.root / "downloads" / hashlib.sha256(url.encode()).hexdigest()[:16] / filename
        with self._key_lock(url, self._download_locks, self._download_locks_guard):
            path.parent.mkdir(parents=True, exist_ok=True)
            partial = path.with_name(path.name + PARTIAL_SUFFIX)
            partial.unlink(missing_ok=True)
            if not path.is_file() or digest_file(path, algorithm) != expected:
                path.unlink(missing_ok=True)
                try:
                    started = time.monotonic()
                    downloaded = 0
                    with open_public(url, timeout=NETWORK_TIMEOUT, hosts=APACHE_HOSTS) as response, partial.open("wb") as output:
                        raw_total = getattr(response, "headers", {}).get("Content-Length")
                        total = int(raw_total) if raw_total and raw_total.isdigit() else None
                        digest = hashlib.new(algorithm)
                        while block := response.read1(1024 * 1024):
                            if time.monotonic() - started > DOWNLOAD_TIMEOUT:
                                raise TimeoutError("Runtime download exceeded deadline")
                            digest.update(block)
                            output.write(block)
                            downloaded += len(block)
                            report_progress(downloaded, total)
                    if digest.hexdigest() != expected:
                        raise ValueError(f"Checksum mismatch: {url}")
                    partial.replace(path)
                finally:
                    partial.unlink(missing_ok=True)
            else:
                size = path.stat().st_size
                report_progress(size, size)
            with self._manifest_lock:
                self.manifest["downloads"][url] = {
                    "path": str(path.relative_to(self.root)), "algorithm": algorithm,
                    "digest": expected, "checksum_url": checksum_url,
                }
                self.save()
        return path

    def reuse(self, url: str) -> tuple[Path, str] | None:
        """Find the verified runtime and archive checksum recorded for a URL without reading its archive."""
        with self._manifest_lock:
            record = self.manifest["downloads"].get(url, {})
        identity = record.get("sha256")
        if not identity:
            return None
        with self._key_lock(identity, self._tree_locks, self._tree_locks_guard):
            root = self._verified_tree(identity)
        return (root, record["digest"]) if root else None

    def unpack(self, archive: Path, url: str) -> Path:
        identity = digest_file(archive, "sha256")
        with self._key_lock(identity, self._tree_locks, self._tree_locks_guard):
            with self._manifest_lock:
                self.manifest["downloads"][url]["sha256"] = identity
                self.save()
            root = self._verified_tree(identity)
            if root:
                return root
            parent = self.root / "runtimes" / identity
            if parent.exists():
                shutil.rmtree(parent)
            partial = parent.with_name(parent.name + PARTIAL_SUFFIX)
            if partial.exists():
                shutil.rmtree(partial)
            parent.parent.mkdir(parents=True, exist_ok=True)
            root = extract_archive(archive, partial)
            name = root.name
            inventory = tree_inventory(root)
            partial.replace(parent)
            with self._manifest_lock:
                self.manifest["trees"][identity] = {"root": name, "archive_sha256": identity, "files": inventory}
                self.save()
            return parent / name

    def _verified_tree(self, identity: str) -> Path | None:
        with self._manifest_lock:
            record = self.manifest["trees"].get(identity)
        if record:
            root = self.root / "runtimes" / identity / record["root"]
            if root.is_dir() and tree_inventory(root) == record["files"]:
                return root
        return None

    def _key_lock(
        self,
        key: str,
        locks: dict[str, threading.Lock],
        guard: threading.Lock,
    ) -> threading.Lock:
        with guard:
            return locks.setdefault(key, threading.Lock())


@contextlib.contextmanager
def locked_cache(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    with (root / "bootstrap.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError(f"Bootstrap cache is in use: {root}") from error
        try:
            yield Cache(root)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def prepare(dist: Path, cache: Path, spark_selector: str, scala_selector: str) -> Path:
    from matrix import select_distributions

    dist = dist.resolve()
    cache = cache.resolve()
    with locked_cache(cache) as store:
        rows = exclude_unsupported_on_host(select_distributions(store.inventory(dist), spark_selector, scala_selector))
        for row in rows:
            for key in ("bundle", "examples"):
                if not Path(row[key]).is_file():
                    raise ValueError(f"Missing supplied {key} JAR: {row[key]}")
        java_homes = prepare_java({java_major_for_spark(row["spark_version"]) for row in rows})
        for major, home in java_homes.items():
            store.manifest["runtimes"][f"sdkman-java-{major}"] = {
                "manager": "SDKMAN", "identifier": JAVA_VERSIONS[major], "home": str(home),
            }
        store.save()
        configurations = _SparkPreparation(store, java_homes).prepare(rows)
        return _save_configurations(store, configurations)


class _SparkPreparation:
    def __init__(self, store: Cache, java_homes: dict[int, Path]) -> None:
        """Bind Spark workers and progress reporting to one locked cache."""
        self._store = store
        self._java_homes = java_homes
        self._interactive = sys.stderr.isatty()
        self._progress = Progress(
            SpinnerColumn(),
            TextColumn("{task.description}"),
            BarColumn(bar_width=None),
            TextColumn("{task.percentage:>3.0f}%"),
            TimeRemainingColumn(),
            console=Console(stderr=True),
            disable=not self._interactive,
            refresh_per_second=8,
        )

    def prepare(self, rows: list[dict]) -> list[dict]:
        configurations: list[dict | None] = [None] * len(rows)
        with self._progress:
            executor = concurrent.futures.ThreadPoolExecutor(max_workers=provisioning_workers(SETTINGS.provisioning_max_parallelism))
            futures = {}
            try:
                for index, row in enumerate(rows):
                    label = escape(f"Spark {row['spark_version']} / Scala {row['scala_binary']}")
                    task = self._progress.add_task(f"{label} · queued", total=100)
                    futures[executor.submit(self._prepare_distribution, row, label, task)] = index
                for future in concurrent.futures.as_completed(futures):
                    configurations[futures[future]] = future.result()
            except BaseException:
                for future in futures:
                    future.cancel()
                executor.shutdown(wait=True, cancel_futures=True)
                raise
            else:
                executor.shutdown(wait=True)
        return [config for config in configurations if config is not None]

    def _prepare_distribution(self, row: dict, label: str, task: TaskID) -> dict:
        version, scala = row["spark_version"], row["scala_binary"]
        try:
            if not self._interactive:
                print(f"Preparing Spark {version} / Scala {scala}: {row['archive']}", flush=True)
            self._progress.update(task, description=f"{label} · verifying")
            reused = self._store.reuse(row["url"])
            if reused:
                spark, expected = reused
            else:
                archive, expected = self._download(row, label, task)
                self._progress.update(task, completed=75, description=f"{label} · extracting")
                spark = self._store.unpack(archive, row["url"])
            self._progress.update(task, completed=88, description=f"{label} · validating")
            _validate_spark(spark, version, scala)
            java = self._java_homes[java_major_for_spark(version)]
            configuration = _spark_configuration(row, spark, java, expected)
            self._progress.update(task, completed=100, description=f"{label} · ready")
            return configuration
        except BaseException:
            self._progress.update(task, description=f"{label} · failed")
            raise

    def _download(self, row: dict, label: str, task: TaskID) -> tuple[Path, str]:
        self._progress.update(task, description=f"{label} · checking checksum")
        with self._store._manifest_lock:
            record = self._store.manifest["downloads"].get(row["url"])
        expected = record["digest"] if record else checksum(
            read_public(row["checksum_url"]).decode(), "sha512",
        )
        stage = "verifying archive" if record else "downloading"
        self._progress.update(task, completed=5, description=f"{label} · {stage}")
        archive = self._store.download(
            row["url"], expected, row["checksum_url"], self._download_progress(row, label, task),
        )
        return archive, expected

    def _download_progress(self, row: dict, label: str, task: TaskID) -> Callable[[int, int | None], None]:
        last_report = time.monotonic()

        def report_progress(downloaded: int, total: int | None) -> None:
            nonlocal last_report
            completed = 5 + 70 * downloaded / total if total else 5
            size = downloaded // (1024 * 1024)
            suffix = f" / {total // (1024 * 1024)} MiB" if total else ""
            if not self._interactive and time.monotonic() - last_report >= 30:
                print(f"  {row['archive']}: {size} MiB downloaded{suffix}", flush=True)
                last_report = time.monotonic()
            self._progress.update(
                task,
                completed=min(completed, 75),
                description=f"{label} · downloading {size} MiB{suffix}",
            )

        return report_progress


def _validate_spark(spark: Path, version: str, scala: str) -> None:
    if not (spark / "bin/spark-submit").is_file() or not (spark / "jars").is_dir():
        raise ValueError("Spark archive is missing spark-submit or jars")
    if not (spark / "jars" / f"spark-core_{scala}-{version}.jar").is_file():
        raise ValueError("Downloaded Spark version does not match selection")
    scala_libraries = list((spark / "jars").glob("scala-library-*.jar"))
    if len(scala_libraries) != 1 or not scala_libraries[0].name.startswith(f"scala-library-{scala}."):
        raise ValueError("Downloaded Spark Scala binary does not match selection")


def _spark_configuration(row: dict, spark: Path, java: Path, expected: str) -> dict:
    version = row["spark_version"]
    bundle_name = BUNDLE_NAME.fullmatch(Path(row["bundle"]).name)
    if not bundle_name:
        raise ValueError(f"Invalid supplied bundle name: {row['bundle']}")
    agent_version = bundle_name[3]
    configuration_id = (
        f"spark-{version}-scala-{row['scala_binary']}-agent-{agent_version}-"
        f"{row['archive'].split('-bin-', 1)[1].removesuffix('.tgz')}"
    )
    return {
        "id": configuration_id, "spark_version": version, "java_major": java_major_for_spark(version),
        "spark_home": str(spark), "java_home": str(java),
        "bundle": str(Path(row["bundle"]).resolve()), "examples": str(Path(row["examples"]).resolve()),
        "provenance": {"spark_url": row["url"], "spark_sha512": expected},
    }


def _save_configurations(store: Cache, configurations: list[dict]) -> Path:
    content = {
        "configurations": configurations, "bootstrap_manifest": str(store.path),
        "input_artifacts": {
            path: digest_file(Path(path), "sha256")
            for path in sorted({
                config[key] for config in configurations for key in ("bundle", "examples")
            })
        }
    }
    identity = hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()[:20]
    path = store.root / "configurations" / f"{identity}.json"
    atomic_json(path, content)
    return path


def _archive_members(source: tarfile.TarFile) -> dict[PurePosixPath, tarfile.TarInfo]:
    names: dict[PurePosixPath, tarfile.TarInfo] = {}
    for member in source.getmembers():
        name = PurePosixPath(member.name)
        if name == PurePosixPath(".") and member.isdir():
            continue
        if name.is_absolute() or ".." in name.parts or not name.parts:
            raise ValueError("Unsafe archive member path")
        _add_archive_member(names, name, member)
    return names


def _add_archive_member(
    names: dict[PurePosixPath, tarfile.TarInfo], name: PurePosixPath, member: tarfile.TarInfo,
) -> None:
    existing = names.get(name)
    if existing is not None:
        if existing.isdir() and member.isdir():
            return
        raise ValueError("Unsupported or duplicate archive member")
    if not any((member.isfile(), member.isdir(), member.issym(), member.islnk())):
        raise ValueError("Unsupported or duplicate archive member")
    names[name] = member


def _archive_root(names: dict[PurePosixPath, tarfile.TarInfo], destination: Path) -> Path:
    roots = {name.parts[0] for name in names}
    if len(roots) != 1:
        raise ValueError("Runtime archive must contain exactly one root")
    root_name = PurePosixPath(next(iter(roots)))
    if root_name in names and not names[root_name].isdir():
        raise ValueError("Runtime archive root must be a directory")
    for name in names:
        if any(parent in names and not names[parent].isdir() for parent in name.parents if parent.parts):
            raise ValueError("Archive member has a non-directory parent")
    return destination / str(root_name)


def _extract_files(
    source: tarfile.TarFile, names: dict[PurePosixPath, tarfile.TarInfo], destination: Path,
) -> None:
    for name, member in names.items():
        target = destination / str(name)
        if member.isdir():
            target.mkdir(parents=True, exist_ok=True)
        elif member.isfile():
            target.parent.mkdir(parents=True, exist_ok=True)
            with source.extractfile(member) as stream, target.open("wb") as output:
                shutil.copyfileobj(stream, output)
            target.chmod(member.mode & 0o777)


def _extract_hard_links(
    names: dict[PurePosixPath, tarfile.TarInfo], destination: Path, root: Path,
) -> None:
    for name, member in names.items():
        if not member.islnk():
            continue
        target = destination / str(name)
        link = destination / member.linkname
        if PurePosixPath(member.linkname).is_absolute() or not link.resolve().is_relative_to(root.resolve()) or not link.is_file():
            raise ValueError("Unsafe archive hard link")
        target.parent.mkdir(parents=True, exist_ok=True)
        os.link(link, target)


def _extract_symlinks(
    names: dict[PurePosixPath, tarfile.TarInfo], destination: Path, root: Path,
) -> None:
    for name, member in names.items():
        if not member.issym():
            continue
        target = destination / str(name)
        if PurePosixPath(member.linkname).is_absolute():
            raise ValueError("Unsafe absolute archive symlink")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.symlink_to(member.linkname)
    for name in names:
        if not (destination / str(name)).resolve().is_relative_to(root.resolve()):
            raise ValueError("Archive link escapes its root")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, default=HERE.parents[1] / "dist")
    parser.add_argument("--cache", type=Path, default=cache_path())
    parser.add_argument("--spark", default="")
    parser.add_argument("--scala", default="")
    args = parser.parse_args()
    try:
        print(prepare(args.dist, args.cache, args.spark, args.scala))
    except (ValueError, OSError, tarfile.TarError) as error:
        parser.exit(2, f"Bootstrap failed: {error}\n")


if __name__ == "__main__":
    main()
