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

import hashlib
import io
import json
import subprocess  # nosec B404
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bootstrap
import matrix
import run as runner
from cache_paths import cache_path
from environment import main, python_command, tool_environment


class CachePathTests(unittest.TestCase):
    def test_platform_defaults_and_linux_xdg(self) -> None:
        cases = (
            ("Darwin", {}, "/dummy/home/Library/Caches/spline-spark-agent/e2e"),
            ("Darwin", {"XDG_CACHE_HOME": "/dummy/xdg"}, "/dummy/home/Library/Caches/spline-spark-agent/e2e"),
            ("Linux", {}, "/dummy/home/.cache/spline-spark-agent/e2e"),
            ("Linux", {"XDG_CACHE_HOME": "/dummy/xdg"}, "/dummy/xdg/spline-spark-agent/e2e"),
            ("Linux", {"XDG_CACHE_HOME": "relative"}, "/dummy/home/.cache/spline-spark-agent/e2e"),
        )
        for system, environment, expected in cases:
            with self.subTest(system=system, environment=environment):
                with patch.dict("os.environ", environment, clear=True), patch("cache_paths.platform.system", return_value=system), patch("cache_paths.Path.home", return_value=Path("/dummy/home")):
                    self.assertEqual(cache_path(), Path(expected))

    def test_explicit_cache_overrides_platform_defaults(self) -> None:
        with patch.dict("os.environ", {"HOME": "/dummy/home", "E2E_CACHE": "~/custom-cache", "XDG_CACHE_HOME": "/dummy/xdg"}, clear=True):
            self.assertEqual(cache_path(), Path("/dummy/home/custom-cache"))

    def test_all_entry_points_use_the_same_default_cache(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            home = Path(temporary).resolve()
            cache = home / ".cache/spline-spark-agent/e2e"
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            requirements = Path(__file__).resolve().parents[1] / "requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())
            with patch.dict("os.environ", {"HOME": str(home)}, clear=True), patch("cache_paths.platform.system", return_value="Linux"):
                with patch("environment.subprocess.call", return_value=0) as launch:
                    self.assertEqual(main(), 0)
                    self.assertEqual(launch.call_args.args[0][0], str(python))
                with patch("bootstrap.prepare", return_value=cache / "config.json") as prepare, patch.object(sys, "argv", ["matrix.py", "init"]):
                    self.assertEqual(matrix.main(), 0)
                    self.assertEqual(prepare.call_args.args[1], cache)
                with patch("bootstrap.prepare", return_value=cache / "config.json") as prepare, patch.object(sys, "argv", ["bootstrap.py"]):
                    bootstrap.main()
                    self.assertEqual(prepare.call_args.args[1], cache)


class EnvironmentTests(unittest.TestCase):
    def test_self_test_rejects_extra_arguments_before_preparing_environment(self) -> None:
        for arguments in (
            ["-s", "/dummy/tests"], ["--start-directory=/dummy/tests"], ["-s/dummy/tests"],
            ["-t", "/dummy"], ["--top-level-directory=/dummy"], ["-t/dummy"],
            ["-k", "dummy"], ["dummy; value"],
        ):
            with self.subTest(arguments=arguments):
                with patch.object(sys, "argv", ["environment.py", "self-test", *arguments]), patch("environment.cache_path") as cache, patch("environment.subprocess.run") as install, patch("environment.subprocess.call") as launch:
                    with self.assertRaisesRegex(ValueError, "self-test does not accept additional arguments"):
                        main()
                cache.assert_not_called()
                install.assert_not_called()
                launch.assert_not_called()

    def test_matrix_arguments_are_forwarded_literally_after_fixed_script(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary).resolve()
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            repo = Path(__file__).resolve().parents[3]
            requirements = repo / "dev/e2e/requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())
            arguments = ["run", "--output", "/dummy/path with spaces; $(dummy)", "--app", "DummyApp"]
            with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), patch.object(sys, "argv", ["environment.py", *arguments]), patch("environment.subprocess.run") as install, patch("environment.subprocess.call", return_value=2) as launch:
                self.assertEqual(main(), 2)
            install.assert_not_called()
            launch.assert_called_once_with([str(python), str(repo / "dev/e2e/matrix.py"), *arguments])

    def test_matrix_and_runner_parsers_preserve_explicit_local_path_controls(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary).resolve()
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            repo = Path(__file__).resolve().parents[3]
            requirements = repo / "dev/e2e/requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())
            runtime_cache = cache / "dummy runtime cache"
            output = cache / "dummy output; $(dummy)"
            configuration = runtime_cache / "configuration.json"
            arguments = [
                "run", "--cache", str(runtime_cache), "--output", str(output),
                "--spark", "3.2-3.5", "--scala", "2.12,2.13",
            ]
            commands: list[list[str]] = []

            def dispatch(command: list[str]) -> int:
                commands.append(command)
                with patch.object(sys, "argv", command[1:]):
                    if command[1] == str(repo / "dev/e2e/matrix.py"):
                        return matrix.main()
                    self.assertEqual(command[1:3], [str(repo / "dev/e2e/run.py"), "run"])
                    return runner.main()

            with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), \
                    patch.object(sys, "argv", ["environment.py", *arguments]), \
                    patch("environment.subprocess.run") as install, \
                    patch("environment.subprocess.call", side_effect=dispatch), \
                    patch("bootstrap.prepare", return_value=configuration) as prepare, \
                    patch("run.load_configurations", return_value=[]) as load, \
                    patch("run.run_suite", return_value={"configurations": []}) as suite, \
                    patch("report.generate_report") as report:
                self.assertEqual(main(), 0)
            install.assert_not_called()
            prepare.assert_called_once_with(repo / "dist", runtime_cache, "3.2-3.5", "2.12,2.13")
            load.assert_called_once_with(configuration)
            self.assertEqual(suite.call_args.args[1], output)
            report.assert_called_once_with([output], output / "report.docx")
            self.assertEqual(len(commands), 2)
            self.assertEqual(commands[0][:2], [str(python), str(repo / "dev/e2e/matrix.py")])
            self.assertFalse(output.exists())

    def test_matrix_parser_rejects_interpreter_and_unrelated_options_before_provisioning(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary).resolve()
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            requirements = Path(__file__).resolve().parents[1] / "requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())

            def dispatch(command: list[str]) -> int:
                with patch.object(sys, "argv", command[1:]):
                    return matrix.main()

            for arguments in (
                ["-c", "dummy"], ["-m", "dummy"], ["run", "-c", "dummy"],
                ["run", "--start-directory", "/dummy/tests"],
                ["run", "--config", "/dummy/config.json"],
                ["run", "--app", "DummyApp"], ["report", "--output", "/dummy/report.docx"],
            ):
                with self.subTest(arguments=arguments):
                    with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), \
                            patch.object(sys, "argv", ["environment.py", *arguments]), \
                            patch("environment.subprocess.run") as install, \
                            patch("environment.subprocess.call", side_effect=dispatch) as launch, \
                            patch("bootstrap.prepare") as prepare, patch("sys.stderr", io.StringIO()), \
                            self.assertRaises(SystemExit) as error:
                        main()
                    self.assertEqual(error.exception.code, 2)
                    install.assert_not_called()
                    prepare.assert_not_called()
                    launch.assert_called_once()

    def test_self_test_runs_unittest_without_runtime_preparation_and_preserves_exit_code(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary).resolve()
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            repo = Path(__file__).resolve().parents[3]
            requirements = repo / "dev/e2e/requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())
            for status in (0, 1):
                with self.subTest(status=status):
                    with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), patch.object(sys, "argv", ["environment.py", "self-test"]), patch("environment.subprocess.run") as install, patch("environment.subprocess.call", return_value=status) as launch, patch("bootstrap.prepare") as prepare:
                        self.assertEqual(main(), status)
                    install.assert_not_called()
                    prepare.assert_not_called()
                    launch.assert_called_once_with([
                        str(python), "-m", "unittest", "discover",
                        "-s", str(repo / "dev/e2e/tests"), "-v",
                    ], cwd=repo)

    def test_cached_environment_does_not_reinstall_requirements(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary)
            python = cache / "venv/bin/python"
            python.parent.mkdir(parents=True)
            python.touch()
            requirements = Path(__file__).resolve().parents[1] / "requirements.txt"
            (cache / "venv/requirements.sha256").write_text(hashlib.sha256(requirements.read_bytes()).hexdigest())
            with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), patch("environment.subprocess.run") as install, patch("environment.subprocess.call", return_value=0) as launch:
                self.assertEqual(main(), 0)
            install.assert_not_called()
            self.assertEqual(launch.call_args.args[0][0], str(python.resolve()))
            self.assertFalse((cache / ".environment.lock").exists())

    def test_concurrent_initialization_fails_without_removing_owner_lock(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary)
            lock = cache / ".environment.lock"
            lock.touch()
            with patch.dict("os.environ", {"E2E_CACHE": str(cache)}), self.assertRaisesRegex(ValueError, "Another environment"):
                main()
            self.assertTrue(lock.exists())

    def test_failing_interpreter_probes_fall_through_to_the_next_candidate(self) -> None:
        probes = [
            subprocess.CalledProcessError(127, "python3.13"), OSError("dummy unusable interpreter"),
            Mock(stdout="3.11\n"),
        ]
        with tempfile.TemporaryDirectory() as temporary, \
                patch("environment.shutil.which", side_effect=lambda name: f"/dummy/{name}"), \
                patch("environment.subprocess.run", side_effect=probes) as execute:
            self.assertEqual(python_command(Path(temporary)), "/dummy/python3.11")
        self.assertEqual(
            [call.args[0][0] for call in execute.call_args_list],
            ["/dummy/python3.13", "/dummy/python3.12", "/dummy/python3.11"],
        )

    def test_uv_checksum_mismatch_prevents_extraction_and_execution(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary)
            name = "uv-aarch64-apple-darwin.tar.gz"
            release = {"assets": [
                {"name": name, "browser_download_url": "https://example.invalid/uv"},
                {"name": name + ".sha256", "browser_download_url": "https://example.invalid/checksum"},
            ]}
            with patch("environment.shutil.which", return_value=None), patch("environment.platform.machine", return_value="arm64"), patch("environment.platform.system", return_value="Darwin"), patch("environment.read_url", side_effect=[json.dumps(release).encode(), b"0" * 64, b"dummy archive"]), patch("environment.subprocess.run") as execute:
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    python_command(cache)
            execute.assert_not_called()
            self.assertFalse((cache / "tools").exists())

    def test_verified_uv_archive_is_reused_and_installs_only_managed_python(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache = Path(temporary)
            name = "uv-aarch64-apple-darwin"
            stream = io.BytesIO()
            with tarfile.open(fileobj=stream, mode="w:gz") as archive:
                member = tarfile.TarInfo(name + "/uv")
                member.size = len(b"synthetic executable")
                archive.addfile(member, io.BytesIO(b"synthetic executable"))
            data = stream.getvalue()
            expected = hashlib.sha256(data).hexdigest()
            url = "https://github.com/astral-sh/uv/releases/download/dummy/" + name + ".tar.gz"
            release = {"assets": [
                {"name": name + ".tar.gz", "browser_download_url": url},
                {"name": name + ".tar.gz.sha256", "browser_download_url": url + ".sha256"},
            ]}
            managed_python = str(cache / "python/bin/python3.13")
            with patch("environment.shutil.which", return_value=None), \
                    patch("environment.platform.machine", return_value="arm64"), \
                    patch("environment.platform.system", return_value="Darwin"), \
                    patch("environment.read_url", side_effect=[
                        json.dumps(release).encode(), expected.encode(), data,
                    ]) as read, \
                    patch("environment.subprocess.run") as execute:
                execute.return_value.stdout = managed_python + "\n"
                self.assertEqual(python_command(cache), managed_python)
                self.assertEqual(python_command(cache), managed_python)
            self.assertEqual(read.call_count, 3)
            uv = str(cache / "tools" / name / name / "uv")
            self.assertEqual(
                [call.args[0] for call in execute.call_args_list],
                [
                    [uv, "python", "install", "3.13"],
                    [uv, "python", "find", "--managed-python", "3.13"],
                ] * 2,
            )
            provenance = json.loads((cache / "tools" / name / "provenance.json").read_text())
            self.assertEqual(provenance, {"url": url, "sha256": expected})

    def test_uv_archive_rejects_traversal_and_links_before_execution(self) -> None:
        for member_name, kind in (
            ("../escape", tarfile.REGTYPE),
            ("/absolute", tarfile.REGTYPE),
            ("uv-aarch64-apple-darwin/uv", tarfile.SYMTYPE),
        ):
            with self.subTest(member=member_name), tempfile.TemporaryDirectory() as temporary:
                cache = Path(temporary)
                name = "uv-aarch64-apple-darwin.tar.gz"
                stream = io.BytesIO()
                with tarfile.open(fileobj=stream, mode="w:gz") as archive:
                    member = tarfile.TarInfo(member_name)
                    member.type = kind
                    member.linkname = "/dummy"
                    archive.addfile(member)
                data = stream.getvalue()
                url = "https://github.com/astral-sh/uv/releases/download/dummy/" + name
                release = {"assets": [
                    {"name": name, "browser_download_url": url},
                    {"name": name + ".sha256", "browser_download_url": url + ".sha256"},
                ]}
                with patch("environment.shutil.which", return_value=None), \
                        patch("environment.platform.machine", return_value="arm64"), \
                        patch("environment.platform.system", return_value="Darwin"), \
                        patch("environment.read_url", side_effect=[
                            json.dumps(release).encode(), hashlib.sha256(data).hexdigest().encode(), data,
                        ]), patch("environment.subprocess.run") as execute, \
                        self.assertRaisesRegex(ValueError, "Unsafe uv archive member"):
                    python_command(cache)
                execute.assert_not_called()
                self.assertFalse((cache / "tools/escape").exists())
                self.assertEqual(list((cache / "tools").iterdir()), [])

    def test_tool_environment_does_not_inherit_personal_settings(self) -> None:
        with tempfile.TemporaryDirectory() as temporary, patch.dict("os.environ", {"DUMMY_PRIVATE_SETTING": "dummy"}):
            environment = tool_environment(Path(temporary))
            self.assertNotIn("DUMMY_PRIVATE_SETTING", environment)
            self.assertEqual(environment["HOME"], str(Path(temporary) / "tool-home"))


if __name__ == "__main__":
    unittest.main()
