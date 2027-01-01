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

import json
import subprocess  # nosec B404
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from matrix import main, select_distributions, select_versions


class SelectorTests(unittest.TestCase):
    def test_numeric_ranges_lists_and_single_versions(self) -> None:
        available = {"2.9", "2.10", "2.11", "2.12", "2.13"}
        self.assertEqual(select_versions("2.9-2.11", available), {"2.9", "2.10", "2.11"})
        self.assertEqual(select_versions("2.12, 2.13", available), {"2.12", "2.13"})
        self.assertEqual(select_versions("2.12", available), {"2.12"})
        self.assertEqual(select_versions("", available), available)

    def test_invalid_or_empty_selection_is_rejected(self) -> None:
        for value in ("3", "3.2.1", "3.5-3.2", "3.2,", "3.2,,3.3", "3.2-3.3-3.4", "3.8", "4.0-4.9"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                select_versions(value, {"3.2", "3.3", "3.5"})

    def test_distribution_selection_retains_variants_without_inventing_pairs(self) -> None:
        rows = [
            {"spark_version": "3.2.4", "scala_binary": "2.12", "archive": "hadoop2"},
            {"spark_version": "3.2.4", "scala_binary": "2.12", "archive": "hadoop3"},
            {"spark_version": "3.5.10", "scala_binary": "2.13", "archive": "hadoop3"},
        ]
        self.assertEqual(select_distributions(rows, "3.2-3.5", "2.12, 2.13"), rows)
        self.assertEqual(select_distributions(rows, "3.2", "2.12"), rows[:2])
        with self.assertRaises(ValueError):
            select_distributions(rows, "3.2", "2.13")

    def test_init_does_not_launch_runner_and_run_passes_generated_config(self) -> None:
        with patch("bootstrap.prepare", return_value=Path("/dummy/config.json")) as prepare, \
                patch("matrix.execution_workers", return_value=(3, "dummy host", "dummy reason")), \
                patch("matrix.subprocess.call", return_value=1) as launch:
            with patch.object(sys, "argv", ["matrix.py", "init", "--spark", "3.2-3.5", "--scala", "2.12,2.13"]):
                self.assertEqual(main(), 0)
            launch.assert_not_called()
            self.assertEqual(prepare.call_args.args[2:], ("3.2-3.5", "2.12,2.13"))
            with patch.object(sys, "argv", ["matrix.py", "run", "--output", "/dummy/results"]):
                self.assertEqual(main(), 1)
            self.assertEqual(launch.call_args.args[0][-4:], ["--config", "/dummy/config.json", "--output", "/dummy/results"])
            self.assertEqual(launch.call_args.args[0][-6:-4], ["--workers", "3"])
            with patch.object(sys, "argv", ["matrix.py", "run"]):
                self.assertEqual(main(), 1)
            output = Path(launch.call_args.args[0][-1])
            self.assertEqual(output.parent, Path(__file__).resolve().parents[3] / "dist/e2e-test-results")

    def test_make_without_selectors_prints_usage_without_starting_python(self) -> None:
        for empty in ("", " "):
            with self.subTest(selector=empty):
                result = subprocess.run(  # nosec B603
                    ["make", "--no-print-directory", "e2e", f"SPARK={empty}", f"SCALA={empty}", "E2E_PYTHON=/missing/e2e-python"],
                    cwd=Path(__file__).resolve().parents[3], check=True, capture_output=True, text=True,
                )
                self.assertIn("Usage: make e2e", result.stdout)
                self.assertIn("make e2e:all", result.stdout)

    def test_make_exports_selectors_and_all_clears_them(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            interpreter = Path(temporary) / "python"
            interpreter.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "print(json.dumps([sys.argv[1:], os.environ.get('SPARK'), os.environ.get('SCALA')]))\n",
                encoding="utf-8",
            )
            interpreter.chmod(0o700)
            for target, action, spark, scala in (
                ("e2e:init", "init", "3.2-3.5", "2.12, 2.13"),
                ("e2e", "run", "3.2-3.5", "2.12, 2.13"),
                ("e2e:all", "run", "", ""),
                ("e2e:self-test", "self-test", "3.2-3.5", "2.12, 2.13"),
            ):
                with self.subTest(target=target):
                    result = subprocess.run(  # nosec B603
                        ["make", "--no-print-directory", target, f"E2E_PYTHON={interpreter}", "SPARK=3.2-3.5", "SCALA=2.12, 2.13"],
                        cwd=Path(__file__).resolve().parents[3], check=True, capture_output=True, text=True,
                    )
                    self.assertEqual(json.loads(result.stdout), [["dev/e2e/environment.py", action], spark, scala])


if __name__ == "__main__":
    unittest.main()
