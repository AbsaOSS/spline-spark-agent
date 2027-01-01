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
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from environment import main, python_command, tool_environment
from cache_paths import cache_path
import bootstrap
import matrix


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

    def test_tool_environment_does_not_inherit_personal_settings(self) -> None:
        with tempfile.TemporaryDirectory() as temporary, patch.dict("os.environ", {"DUMMY_PRIVATE_SETTING": "dummy"}):
            environment = tool_environment(Path(temporary))
            self.assertNotIn("DUMMY_PRIVATE_SETTING", environment)
            self.assertEqual(environment["HOME"], str(Path(temporary) / "tool-home"))


if __name__ == "__main__":
    unittest.main()
