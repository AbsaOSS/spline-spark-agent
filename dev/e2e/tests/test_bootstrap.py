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

import concurrent.futures
import contextlib
import fcntl
import hashlib
import io
import json
import shutil
import sys
import tarfile
import threading
import time
import unittest
import urllib.error
import uuid
import zipfile
from pathlib import Path
from unittest.mock import patch

from rich.console import Console as RichConsole

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bootstrap import Cache, checksum, digest_file, extract_archive, java_major_for_spark, prepare
from run import load_configurations


def archive_bytes(files: dict[str, bytes], links: list[tuple[str, str, bytes]]) -> bytes:
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w:gz") as archive:
        for name, content in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(content)
            member.mode = 0o755
            archive.addfile(member, io.BytesIO(content))
        for name, target, kind in links:
            member = tarfile.TarInfo(name)
            member.type = kind
            member.linkname = target
            archive.addfile(member)
    return output.getvalue()


def jar_bytes() -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr("dummy.txt", "synthetic")
    return stream.getvalue()


class BootstrapTests(unittest.TestCase):
    def test_java_major_policy_matches_supported_spark_lines(self) -> None:
        for version, major in (("2.4.8", 8), ("3.0.3", 11), ("3.2.4", 11), ("3.3.4", 17), ("3.5.8", 17)):
            with self.subTest(version=version):
                self.assertEqual(java_major_for_spark(version), major)

    def test_digest_file_matches_standard_library_digest(self) -> None:
        path = self.root / "digest.txt"
        path.write_bytes(b"synthetic archive")
        self.assertEqual(digest_file(path, "sha512"), hashlib.sha512(path.read_bytes()).hexdigest())

    def test_checksum_supports_plain_gnu_bsd_and_wrapped_apache_formats(self) -> None:
        expected = hashlib.sha512(b"synthetic archive").hexdigest()
        groups = [expected[index:index + 8].upper() for index in range(0, len(expected), 8)]
        wrapped = "\n    ".join(" ".join(groups[index:index + 5]) for index in range(0, len(groups), 5))
        for text in (
            expected,
            f"{expected}  dummy.tgz\n",
            f"{expected} *dummy.tgz\n",
            f"SHA512 (dummy.tgz) = {expected}\n",
            f"dummy.tgz: {wrapped}\n",
        ):
            with self.subTest(text=text):
                self.assertEqual(checksum(text, "sha512"), expected)

    def test_wrapped_checksum_rejects_incomplete_ambiguous_and_invalid_values(self) -> None:
        expected = hashlib.sha512(b"synthetic archive").hexdigest()
        groups = " ".join(expected[index:index + 8] for index in range(0, len(expected), 8))
        for text in (
            f"dummy.tgz: {groups[:-8]}\n",
            f"dummy.tgz: {groups} 00000000\n",
            f"dummy.tgz: {groups.replace(groups[:8], 'not-hex!')}\n",
            f"dummy.tgz: {groups}\nother.tgz: {groups}\n",
            f"{expected}\ndummy.tgz: {groups}\n",
            f"{expected}\n{expected}\n",
        ):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "Expected exactly one sha512 checksum"):
                checksum(text, "sha512")

    def test_checksum_rejects_long_malformed_payloads(self) -> None:
        for text in (
            "dummy.tgz:" + " " * 100_000 + "!",
            "dummy.tgz:" + "a " * 50_000 + "!",
            "a" * 100_000,
            "dummy" * 20_000 + ":\nnot-a-checksum",
        ):
            with self.subTest(length=len(text)), self.assertRaisesRegex(
                ValueError, "Expected exactly one sha512 checksum",
            ):
                checksum(text, "sha512")

    def test_archive_with_wrapped_checksum_is_verified_during_preparation(self) -> None:
        row = self.rows[0]
        expected = hashlib.sha512(self.network[row["url"]]).hexdigest()
        groups = " ".join(expected[index:index + 8] for index in range(0, len(expected), 8))
        self.network[row["checksum_url"]] = f"{row['archive']}: {groups}\n".encode()
        path = prepare(self.dist, self.cache, "3.5", "2.13")
        self.assertTrue(load_configurations(path)[0].spark_home.is_dir())
        self.network[row["url"]] = b"corrupted archive"
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            prepare(self.dist, self.root / "other-cache", "3.5", "2.13")

    def setUp(self) -> None:
        self.root = (Path.cwd() / f".bootstrap-tests-{uuid.uuid4().hex}").resolve()
        self.root.mkdir()
        self.addCleanup(shutil.rmtree, self.root)
        self.dist = self.root / "dist"
        self.dist.mkdir()
        self.cache = self.root / "cache"
        self.network: dict[str, bytes] = {}
        self.requests: list[str] = []
        self.java_homes: dict[int, Path] = {}
        self.rows = [self.distribution("3.5.8", "2.13", "hadoop3"), self.distribution("2.4.8", "2.11", "without-hadoop")]
        self.add_jdk(17)
        self.add_jdk(8)
        self.add_jdk(11)
        self.enterContext(patch("bootstrap.open_public", side_effect=self.urlopen))
        self.discovery = self.enterContext(patch("bootstrap.discover", side_effect=lambda dist: {"distributions": self.rows}))
        self.java_preparation = self.enterContext(patch(
            "bootstrap.prepare_java", side_effect=lambda majors: {major: self.java_homes[major] for major in majors},
        ))

    def publish(self, url: str, content: bytes, algorithm: str) -> None:
        self.network[url] = content
        self.network[url + "." + algorithm] = hashlib.new(algorithm, content).hexdigest().encode()

    def distribution(self, version: str, scala: str, packaging: str) -> dict:
        minor = version.rsplit(".", 1)[0]
        bundle = self.dist / f"spark-{minor}-spline-agent-bundle_{scala}-1.0.jar"
        bundle.write_bytes(b"synthetic bundle")
        examples = self.dist / f"examples_{scala}-1.0.jar"
        examples.write_bytes(b"synthetic examples")
        name = f"spark-{version}-bin-{packaging}" + ("-scala2.13" if scala == "2.13" else "")
        url = f"https://archive.apache.org/dist/spark/spark-{version}/{name}.tgz"
        files = {
            f"{name}/bin/spark-submit": b"synthetic Spark launcher",
            f"{name}/jars/scala-library-{scala}.12.jar": jar_bytes(),
            f"{name}/jars/spark-core_{scala}-{version}.jar": jar_bytes(),
            f"{name}/jars/commons-io-2.11.0.jar": jar_bytes(),
            f"{name}/jars/commons-compress-1.21.jar": jar_bytes(),
            f"{name}/jars/guava-14.0.1.jar": jar_bytes(),
            f"{name}/RELEASE": f"Spark {version} built for Hadoop 2.7.3\nBuild flags: -Phadoop-provided".encode(),
        }
        self.publish(url, archive_bytes(files, []), "sha512")
        return {
            "bundle": str(bundle), "examples": str(examples), "spark_version": version, "scala_binary": scala,
            "archive": name + ".tgz", "url": url, "checksum_url": url + ".sha512",
        }

    def add_jdk(self, major: int) -> None:
        home = self.root / "sdkman" / str(major)
        (home / "bin").mkdir(parents=True)
        for tool in ("java", "javac", "jar"):
            (home / "bin" / tool).write_bytes(b"synthetic executable")
        self.java_homes[major] = home

    def urlopen(self, url: str, timeout: int, hosts: frozenset[str]) -> io.BytesIO:
        self.assertGreater(timeout, 0)
        self.requests.append(url)
        if url not in self.network:
            raise urllib.error.HTTPError(url, 404, "Synthetic missing URL", {}, io.BytesIO())
        return io.BytesIO(self.network[url])

    def test_selected_prepare_is_runnable_and_frozen(self) -> None:
        path = prepare(self.dist, self.cache, "3.5", "2.13")
        self.assertTrue(path.is_absolute())
        configurations = load_configurations(path)
        self.assertEqual(len(configurations), 1)
        config = configurations[0]
        self.assertEqual(config.java_major, 17)
        self.assertTrue((config.spark_home / "bin/spark-submit").is_file())
        self.assertTrue(all((config.java_home / "bin" / tool).is_file() for tool in ("java", "javac", "jar")))
        self.assertFalse(any("spark-2.4" in url for url in self.requests))
        self.assertFalse(any("apache-maven" in url for url in self.requests))
        manifest = json.loads((self.cache / "manifest.json").read_text())
        self.assertTrue(all(record["digest"] for record in manifest["downloads"].values()))
        self.assertEqual(list((self.cache / "downloads").rglob("*.jar")), [])
        self.assertFalse((self.cache / "maven").exists())
        self.java_preparation.assert_called_once_with({17})
        self.assertEqual(manifest["runtimes"]["sdkman-java-17"]["home"], str(config.java_home))
        with patch("bootstrap.open_public", side_effect=AssertionError("Runtime reuse must not access the network")):
            self.assertEqual(prepare(self.dist, self.cache, "3.5", "2.13"), path)
        self.assertEqual(self.discovery.call_count, 1)

    def test_java_11_policy_and_corrupted_runtime_are_repaired_from_verified_archive(self) -> None:
        self.rows.append(self.distribution("3.2.4", "2.12", "hadoop3.2"))
        path = prepare(self.dist, self.cache, "3.2", "2.12")
        config = load_configurations(path)[0]
        self.assertEqual(config.java_major, 11)
        launcher = config.spark_home / "bin/spark-submit"
        launcher.write_bytes(b"corrupted")
        with patch("bootstrap.open_public", side_effect=AssertionError("Verified archive must be reused")):
            prepare(self.dist, self.cache, "3.2", "2.12")
        self.assertEqual(launcher.read_bytes(), b"synthetic Spark launcher")

    def test_verified_runtime_is_reused_without_reading_its_archive(self) -> None:
        path = prepare(self.dist, self.cache, "3.5", "2.13")
        launcher = load_configurations(path)[0].spark_home / "bin/spark-submit"
        url = self.rows[0]["url"]
        record = json.loads((self.cache / "manifest.json").read_text())["downloads"][url]
        archive = self.cache / record["path"]
        self.assertEqual(record["sha256"], hashlib.sha256(self.network[url]).hexdigest())
        archive.write_bytes(b"corrupted archive")
        with patch("bootstrap.open_public", side_effect=AssertionError("Verified runtime must be reused")):
            self.assertEqual(prepare(self.dist, self.cache, "3.5", "2.13"), path)
        self.assertEqual(archive.read_bytes(), b"corrupted archive")
        launcher.write_bytes(b"corrupted")
        self.requests.clear()
        self.assertEqual(prepare(self.dist, self.cache, "3.5", "2.13"), path)
        self.assertEqual(self.requests, [url])
        self.assertEqual(archive.read_bytes(), self.network[url])
        self.assertEqual(launcher.read_bytes(), b"synthetic Spark launcher")

    def test_cache_without_recorded_archive_identity_is_upgraded_in_place(self) -> None:
        path = prepare(self.dist, self.cache, "3.5", "2.13")
        manifest_path = self.cache / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        identity = manifest["downloads"][self.rows[0]["url"]].pop("sha256")
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        runtime = self.cache / "runtimes" / identity
        created = runtime.stat().st_ino
        with patch("bootstrap.open_public", side_effect=AssertionError("Verified archive must be reused")):
            self.assertEqual(prepare(self.dist, self.cache, "3.5", "2.13"), path)
        self.assertEqual(json.loads(manifest_path.read_text())["downloads"][self.rows[0]["url"]]["sha256"], identity)
        self.assertEqual(runtime.stat().st_ino, created)

    def test_required_java_majors_are_prepared_together_once(self) -> None:
        self.rows.append(self.distribution("3.2.4", "2.12", "hadoop3.2"))
        self.rows.append(self.distribution("2.4.8", "2.11", "hadoop2.7"))
        path = prepare(self.dist, self.cache, "", "")
        self.java_preparation.assert_called_once_with({8, 11, 17})
        self.assertEqual({config.java_major for config in load_configurations(path)}, {8, 11, 17})

    def test_spark_distributions_download_concurrently_and_keep_inventory_order(self) -> None:
        self.rows.extend((
            self.distribution("3.2.4", "2.12", "hadoop3.2"),
            self.distribution("3.3.4", "2.12", "hadoop3"),
        ))
        barrier = threading.Barrier(3)
        original_download = Cache.download

        def wait_for_workers(store, url, expected, checksum_url, report_progress):
            barrier.wait(timeout=5)
            return original_download(store, url, expected, checksum_url, report_progress)

        with patch.object(Cache, "download", wait_for_workers), patch("bootstrap.provisioning_workers", return_value=3):
            path = prepare(self.dist, self.cache, "", "")
        configurations = load_configurations(path)
        self.assertEqual([config.spark_version for config in configurations], ["3.5.8", "3.2.4", "3.3.4"])
        manifest = json.loads((self.cache / "manifest.json").read_text())
        self.assertEqual(len(manifest["downloads"]), 3)
        self.assertFalse(list(self.cache.rglob("*.partial")))

    def test_interruption_while_queueing_distributions_waits_for_the_one_already_started(self) -> None:
        self.rows.append(self.distribution("3.3.4", "2.12", "hadoop3"))
        submit = concurrent.futures.ThreadPoolExecutor.submit
        download = Cache.download
        downloaded = threading.Event()

        def interrupted_submit(executor, task, row, *progress):
            if row["spark_version"] == "3.3.4":
                raise KeyboardInterrupt
            return submit(executor, task, row, *progress)

        def slow_download(store, *request):
            time.sleep(0.2)
            result = download(store, *request)
            downloaded.set()
            return result

        with patch.object(concurrent.futures.ThreadPoolExecutor, "submit", interrupted_submit), \
                patch.object(Cache, "download", slow_download), self.assertRaises(KeyboardInterrupt):
            prepare(self.dist, self.cache, "", "")
        self.assertTrue(downloaded.is_set())
        self.assertEqual(len([url for url in self.requests if url.endswith(".tgz")]), 1)

    def test_multiple_bundle_versions_for_same_distribution_get_unique_configuration_ids(self) -> None:
        original = self.rows[0]
        bundle = self.dist / "spark-3.5-spline-agent-bundle_2.13-2.0.jar"
        examples = self.dist / "examples_2.13-2.0.jar"
        bundle.write_bytes(b"synthetic bundle version two")
        examples.write_bytes(b"synthetic examples version two")
        self.rows.append({**original, "bundle": str(bundle), "examples": str(examples)})

        path = prepare(self.dist, self.cache, "3.5", "2.13")

        configurations = load_configurations(path)
        self.assertEqual(len(configurations), 2)
        self.assertEqual(len({config.id for config in configurations}), 2)
        self.assertEqual(
            {config.bundle.name for config in configurations},
            {Path(original["bundle"]).name, bundle.name},
        )
        self.assertIn("agent-1.0-", configurations[0].id)
        self.assertIn("agent-2.0-", configurations[1].id)

    def test_interactive_preparation_renders_distribution_progress_bar(self) -> None:
        output = io.StringIO()
        console = RichConsole(file=output, force_terminal=True, width=120)
        with patch("bootstrap.Console", return_value=console), \
                patch("bootstrap.sys.stderr.isatty", return_value=True):
            prepare(self.dist, self.cache, "3.5", "2.13")
        rendered = output.getvalue()
        self.assertIn("Spark 3.5.8 / Scala 2.13", rendered)
        self.assertIn("ready", rendered)
        self.assertIn("━", rendered)

    def test_sdkman_failure_stops_before_spark_downloads(self) -> None:
        self.java_preparation.side_effect = ValueError("SDKMAN is required")
        with self.assertRaisesRegex(ValueError, "SDKMAN is required"):
            prepare(self.dist, self.cache, "3.5", "2.13")
        self.assertEqual(self.requests, [])

    def test_missing_examples_and_unmatched_selectors_download_nothing(self) -> None:
        Path(self.rows[0]["examples"]).unlink()
        with self.assertRaisesRegex(ValueError, "Missing supplied examples"):
            prepare(self.dist, self.cache, "3.5", "2.13")
        with self.assertRaises(ValueError):
            prepare(self.dist, self.cache, "3.6", "")
        self.assertEqual(self.requests, [])
        self.java_preparation.assert_not_called()

    def test_bundle_without_examples_blocks_only_a_run_that_selects_it(self) -> None:
        incomplete = self.distribution("3.3.4", "2.12", "hadoop3")
        self.rows.append(incomplete)
        Path(incomplete["examples"]).unlink()
        path = prepare(self.dist, self.cache, "3.5", "2.13")
        self.assertEqual([config.spark_version for config in load_configurations(path)], ["3.5.8"])
        with self.assertRaisesRegex(ValueError, "Missing supplied examples"):
            prepare(self.dist, self.cache, "3.3", "2.12")

    def test_cache_lock_is_failfast_and_does_not_discover(self) -> None:
        self.cache.mkdir()
        with (self.cache / "bootstrap.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(ValueError, "cache is in use"):
                prepare(self.dist, self.cache, "3.5", "2.13")
        self.discovery.assert_not_called()
        self.assertEqual(self.requests, [])

    def test_inventory_separates_rebuilt_artifacts_and_checkouts_without_redownloading(self) -> None:
        original_path = prepare(self.dist, self.cache, "3.5", "2.13")
        clone = self.root / "other-checkout/dist"
        shutil.copytree(self.dist, clone)
        original_rows = self.rows
        self.rows = [{**row, "bundle": str(clone / Path(row["bundle"]).name),
                      "examples": str(clone / Path(row["examples"]).name)} for row in self.rows]
        cloned_path = prepare(clone, self.cache, "3.5", "2.13")
        self.assertEqual(load_configurations(cloned_path)[0].bundle.parent, clone)
        self.assertEqual(self.discovery.call_count, 2)
        self.rows = original_rows
        Path(self.rows[0]["examples"]).write_bytes(b"changed examples")
        self.requests.clear()
        rebuilt_path = prepare(self.dist, self.cache, "3.5", "2.13")
        self.assertNotEqual(rebuilt_path, original_path)
        self.assertEqual(self.discovery.call_count, 3)
        self.assertEqual(self.requests, [])

    def test_interrupted_and_bad_downloads_never_become_cached_archives(self) -> None:
        self.cache.mkdir()
        store = Cache(self.cache)
        url = "https://archive.apache.org/dist/spark/dummy.tgz"
        content = b"synthetic archive"
        expected = hashlib.sha512(content).hexdigest()

        def report_progress(downloaded: int, total: int | None) -> None:
            pass

        self.network[url] = b"truncated"
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            store.download(url, expected, url + ".sha512", report_progress)
        self.assertEqual(list(self.cache.rglob("*.tgz")), [])
        self.assertEqual(list(self.cache.rglob("*.partial")), [])
        class InterruptedDownload(io.BytesIO):
            def read1(self, size: int) -> bytes:
                if self.tell():
                    raise OSError("Synthetic interrupted connection")
                return super().read1(3)

        with patch("bootstrap.open_public", return_value=InterruptedDownload(content)):
            with self.assertRaisesRegex(OSError, "interrupted connection"):
                store.download(url, expected, url + ".sha512", report_progress)
        self.assertEqual(list(self.cache.rglob("*.partial")), [])
        self.network[url] = content
        path = store.download(url, expected, url + ".sha512", report_progress)
        path.with_name(path.name + ".partial").write_bytes(b"interrupted previous attempt")
        path.write_bytes(b"corrupted cached archive")
        self.assertEqual(store.download(url, expected, url + ".sha512", report_progress).read_bytes(), content)
        self.assertEqual(list(self.cache.rglob("*.partial")), [])

    def test_hadoop_free_entries_in_frozen_inventory_are_not_provisioned(self) -> None:
        prepare(self.dist, self.cache, "", "")
        self.assertFalse(any("spark-2.4" in url for url in self.requests))
        self.requests.clear()
        with self.assertRaisesRegex(ValueError, "Unsupported version"):
            prepare(self.dist, self.cache, "2.4", "2.11")
        self.assertEqual(self.requests, [])

    def host(self, system: str, machine: str):
        return patch("bootstrap.platform", system=lambda: system, machine=lambda: machine)

    def test_apple_silicon_skips_spark_lines_without_a_native_snappy(self) -> None:
        self.rows.extend((
            self.distribution("2.2.3", "2.11", "hadoop2.7"),
            self.distribution("2.3.4", "2.11", "hadoop2.7"),
            self.distribution("2.4.8", "2.11", "hadoop2.7"),
        ))
        output, errors = io.StringIO(), io.StringIO()
        with self.host("Darwin", "arm64"), contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            path = prepare(self.dist, self.cache, "", "")
        self.assertEqual([config.spark_version for config in load_configurations(path)], ["3.5.8", "2.4.8"])
        self.assertFalse(any("spark-2.2" in url or "spark-2.3" in url for url in self.requests))
        self.java_preparation.assert_called_once_with({8, 17})
        self.assertIn("Skipping Spark 2.2.3 / Scala 2.11", errors.getvalue())
        self.assertIn("Skipping Spark 2.3.4 / Scala 2.11", errors.getvalue())
        self.assertNotIn("Skipping", output.getvalue())

    def test_apple_silicon_rejects_a_selection_of_only_unsupported_spark_lines(self) -> None:
        self.rows.append(self.distribution("2.3.4", "2.11", "hadoop2.7"))
        with self.host("Darwin", "arm64"), contextlib.redirect_stderr(io.StringIO()), \
                self.assertRaisesRegex(ValueError, "Apple silicon"):
            prepare(self.dist, self.cache, "2.3", "")
        self.assertEqual(self.requests, [])
        self.java_preparation.assert_not_called()

    def test_other_hosts_keep_every_selected_spark_line(self) -> None:
        self.rows.append(self.distribution("2.3.4", "2.11", "hadoop2.7"))
        for system, machine in (("Linux", "x86_64"), ("Linux", "aarch64"), ("Darwin", "x86_64")):
            with self.subTest(system=system, machine=machine), self.host(system, machine), \
                    contextlib.redirect_stderr(io.StringIO()) as errors:
                path = prepare(self.dist, self.cache, "2.3", "")
                self.assertEqual([config.spark_version for config in load_configurations(path)], ["2.3.4"])
                self.assertNotIn("Skipping", errors.getvalue())

    def test_unsafe_archives_are_rejected_without_writing_outside_root(self) -> None:
        cases = [
            ({"../escape": b"dummy"}, []),
            ({"/absolute": b"dummy"}, []),
            ({}, [("root", "../../escape", tarfile.SYMTYPE)]),
            ({"root/file": b"dummy"}, [("root/link", "../../escape", tarfile.SYMTYPE)]),
            ({"root/file": b"dummy"}, [("root/link", "/absolute", tarfile.SYMTYPE)]),
            ({"root/file": b"dummy"}, [("root/link", "../escape", tarfile.LNKTYPE)]),
            ({"root/link/file": b"dummy"}, [("root/link", ".", tarfile.SYMTYPE)]),
            ({"root/file": b"dummy"}, [("root/link", "dummy", tarfile.FIFOTYPE)]),
            ({"root/file": b"dummy"}, [
                ("root/link", "other", tarfile.SYMTYPE), ("root/other", "../../escape", tarfile.SYMTYPE),
            ]),
        ]
        for index, (files, links) in enumerate(cases):
            with self.subTest(index=index):
                archive = self.root / f"unsafe-{index}.tgz"
                archive.write_bytes(archive_bytes(files, links))
                destination = self.root / f"unpacked-{index}"
                with self.assertRaises(ValueError):
                    extract_archive(archive, destination)
                self.assertFalse(destination.exists())
        self.assertFalse((self.root / "escape").exists())

    def test_safe_relative_archive_links_remain_inside_runtime(self) -> None:
        archive = self.root / "safe.tgz"
        archive.write_bytes(archive_bytes({"jdk/bin/java": b"synthetic"}, [
            ("jdk/bin/javac", "java", tarfile.SYMTYPE),
            ("jdk/bin/jar", "jdk/bin/java", tarfile.LNKTYPE),
        ]))
        root = extract_archive(archive, self.root / "unpacked")
        self.assertEqual((root / "bin/javac").read_bytes(), b"synthetic")
        self.assertEqual((root / "bin/jar").read_bytes(), b"synthetic")

    def test_repeated_directories_are_allowed_but_duplicate_files_are_rejected(self) -> None:
        for kind in (tarfile.DIRTYPE, tarfile.REGTYPE):
            with self.subTest(kind=kind):
                archive = self.root / f"duplicate-{kind.decode()}.tgz"
                archive.write_bytes(archive_bytes({}, [
                    ("runtime/lib", "", kind), ("runtime/lib", "", kind),
                ]))
                destination = self.root / f"unpacked-{kind.decode()}"
                if kind == tarfile.DIRTYPE:
                    root = extract_archive(archive, destination)
                    self.assertTrue((root / "lib").is_dir())
                else:
                    with self.assertRaisesRegex(ValueError, "duplicate"):
                        extract_archive(archive, destination)


if __name__ == "__main__":
    unittest.main()
