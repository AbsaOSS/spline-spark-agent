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

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from settings import load_settings
import run as runner


CONFIG = """
[java_versions]
8 = "8.0.1-dummy"
11 = "11.0.1-dummy"
17 = "17.0.1-dummy"

[apps]
ProducerJob = "dummy.batch.ProducerJob"
MiddleJob = "dummy.batch.MiddleJob"
ConsumerJob = "dummy.batch.ConsumerJob"

[prerequisites]
MiddleJob = ["ProducerJob", "batch/dummy-input"]
ConsumerJob = ["MiddleJob", "batch/dummy-output"]

[provisioning]
spark_workers = 3

[timeouts]
network = 3
download = 7
jdk_install = 11
jdk_version = 13
job = 17
process_shutdown = 19
"""


class SettingsTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = self.enterContext(tempfile.TemporaryDirectory(prefix="e2e-settings-tests-"))
        self.path = Path(temporary) / "config.toml"
        self.path.write_text(CONFIG, encoding="utf-8")

    def test_loads_structured_settings_and_preserves_job_order(self) -> None:
        with patch.dict(os.environ, {"E2E_JOB_TIMEOUT": "999", "E2E_JAVA_VERSIONS": "dummy"}):
            settings = load_settings(self.path)
        self.assertEqual(settings.java_versions, {8: "8.0.1-dummy", 11: "11.0.1-dummy", 17: "17.0.1-dummy"})
        self.assertEqual(list(settings.apps), ["ProducerJob", "MiddleJob", "ConsumerJob"])
        self.assertEqual(settings.prerequisites["ConsumerJob"], ("MiddleJob", "batch/dummy-output"))
        self.assertEqual(settings.spark_workers, 3)
        self.assertEqual(
            (settings.network_timeout, settings.download_timeout, settings.jdk_install_timeout,
             settings.jdk_version_timeout, settings.job_timeout, settings.process_shutdown_timeout),
            (3, 7, 11, 13, 17, 19),
        )

    def test_missing_file_and_malformed_toml_are_rejected(self) -> None:
        self.path.unlink()
        with self.assertRaisesRegex(ValueError, "settings file is missing"):
            load_settings(self.path)
        self.path.write_text("[broken", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Invalid TOML"):
            load_settings(self.path)

    def test_missing_and_non_table_sections_keep_validation_errors(self) -> None:
        for name in ("java_versions", "apps", "prerequisites", "timeouts", "provisioning"):
            for replacement in ("[unused]", f"[[{name}]]"):
                with self.subTest(section=name, replacement=replacement):
                    self.path.write_text(CONFIG.replace(f"[{name}]", replacement), encoding="utf-8")
                    with self.assertRaises(ValueError) as raised:
                        load_settings(self.path)
                    self.assertEqual(str(raised.exception), f"{name} must be a TOML table in {self.path}")

    def test_job_names_remain_ascii_identifiers(self) -> None:
        self.path.write_text(CONFIG.replace("ProducerJob", "Producer_Job9"), encoding="utf-8")
        self.assertIn("Producer_Job9", load_settings(self.path).apps)
        for name in ("ProducerJób", "ProducerJob١"):
            with self.subTest(name=name):
                self.path.write_text(CONFIG.replace("ProducerJob = ", f'"{name}" = '), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "apps must map job names"):
                    load_settings(self.path)

    def test_invalid_jdk_versions_and_job_classes_are_rejected(self) -> None:
        cases = (
            (CONFIG.replace('8 = "8.0.1-dummy"\n', ""), "java_versions"),
            (CONFIG.replace('17 = "17.0.1-dummy"', '17 = "11.0.1-dummy"'), "java_versions"),
            (CONFIG.replace('17 = "17.0.1-dummy"', '17 = "../dummy"'), "java_versions"),
            (CONFIG.replace('"dummy.batch.ConsumerJob"', '"ConsumerJob"'), "fully qualified"),
        )
        for content, message in cases:
            with self.subTest(message=message):
                self.path.write_text(content, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, message):
                    load_settings(self.path)

    def test_invalid_prerequisites_are_rejected(self) -> None:
        cases = (
            (CONFIG.replace('"MiddleJob", "batch/dummy-output"', '"UnknownJob", "batch/dummy-output"'), "producer before"),
            (CONFIG.replace('"ProducerJob", "batch/dummy-input"', '"ConsumerJob", "batch/dummy-input"'), "producer before"),
            (CONFIG.replace('"MiddleJob", "batch/dummy-output"', '"MiddleJob"'), "pairs"),
            (CONFIG.replace('"batch/dummy-output"', '"/dummy-output"'), "relative to data/output"),
            (CONFIG.replace('"batch/dummy-output"', '"../dummy-output"'), "relative to data/output"),
            (CONFIG.replace('"batch/dummy-output"', '""'), "relative to data/output"),
        )
        for content, message in cases:
            with self.subTest(message=message):
                self.path.write_text(content, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, message):
                    load_settings(self.path)

    def test_timeouts_must_be_present_positive_integers(self) -> None:
        for value in ("0", "-1", "true", "false", "1.5", '"17"'):
            with self.subTest(value=value):
                self.path.write_text(CONFIG.replace("job = 17", f"job = {value}"), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "timeouts.job must be a positive integer"):
                    load_settings(self.path)
        self.path.write_text(CONFIG.replace("job = 17\n", ""), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "timeouts.job must be a positive integer"):
            load_settings(self.path)

    def test_spark_worker_count_must_be_positive_integer(self) -> None:
        for value in ("0", "-1", "true", "false", "1.5", '"3"'):
            with self.subTest(value=value):
                self.path.write_text(CONFIG.replace("spark_workers = 3", f"spark_workers = {value}"), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "provisioning.spark_workers must be a positive integer"):
                    load_settings(self.path)
        self.path.write_text(CONFIG.replace("spark_workers = 3\n", ""), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "provisioning.spark_workers must be a positive integer"):
            load_settings(self.path)

    def test_runner_uses_configured_timeout_and_selects_all_required_producers(self) -> None:
        settings = load_settings(self.path)
        for arguments, expected_timeout in (([], 17), (["--timeout", "23"], 23)):
            with self.subTest(arguments=arguments), patch.object(runner, "SETTINGS", settings), \
                    patch.object(runner, "APPS", settings.apps), \
                    patch.object(runner, "PREREQUISITES", settings.prerequisites), \
                    patch.object(runner, "load_configurations", return_value=[]), \
                    patch.object(runner, "run_suite", return_value={"configurations": []}) as suite, \
                    patch("report.generate_report"), \
                    patch.object(sys, "argv", [
                        "run.py", "run", "--config", str(self.path), "--output", str(self.path.parent / "results"),
                        "--app", "ConsumerJob", *arguments,
                    ]):
                self.assertEqual(runner.main(), 0)
            self.assertEqual(suite.call_args.args[2], ["ProducerJob", "MiddleJob", "ConsumerJob"])
            self.assertEqual(suite.call_args.args[3], expected_timeout)


if __name__ == "__main__":
    unittest.main()
