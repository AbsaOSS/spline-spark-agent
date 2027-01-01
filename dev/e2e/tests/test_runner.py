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

import io
import json
import os
import re
import sys
import tempfile
import threading
import time
import unittest
import zipfile
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from rich.console import Console as RichConsole
from rich.text import Text

import run as runner
from run import Configuration, launch, preflight, result_summary, run_suite
from workloads import APPS


class PreflightTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.config = Configuration(
            id="dummy", spark_version="3.5.10", java_major=17, spark_home=self.root / "spark",
            java_home=self.root / "java", bundle=self.root / "spark-3.5-spline-agent-bundle_2.13-1.0.jar",
            examples=self.root / "examples_2.13-1.0.jar",
        )
        (self.config.java_home / "bin").mkdir(parents=True)
        for executable in ("java", "javac", "jar"):
            (self.config.java_home / "bin" / executable).touch()
        self.config.bundle.touch()
        with zipfile.ZipFile(self.config.examples, "w") as archive:
            for class_name in APPS.values():
                archive.writestr(class_name.replace(".", "/") + ".class", b"dummy class")
        stock = self.config.spark_home / "examples/jars/spark-examples_2.13-3.5.10.jar"
        stock.parent.mkdir(parents=True)
        stock.touch()
        self.runtime = {
            "SPARK": "3.5.10", "SCALA": "2.13.99", "HADOOP": "3.3.0-dummy",
            "JAVA_VENDOR": "Dummy vendor", "JAVA_RUNTIME": "17-dummy", "JAVA_SPEC": "17",
            "ARCH": "dummy-arch", "PROCESSORS": "1",
        }
        self.commands: list[tuple[str, list[str]]] = []
        self.outcomes: dict[str, tuple[int, bool]] = {}

    def test_packaged_probe_commands_and_runtime_for_supported_java_majors(self) -> None:
        for major in (8, 11, 17):
            with self.subTest(major=major):
                config = replace(self.config, java_major=major)
                self.runtime["JAVA_SPEC"] = "1.8" if major == 8 else str(major)
                self.commands.clear()
                root = self.root / f"java-{major}"
                with patch("run.launch", side_effect=self._launch):
                    values = preflight(config, root, 7)
                work = root / "preflight/work"
                classes = work / "classes"
                self.assertEqual(self.commands[0], ("compile", [
                    str(config.java_home / "bin/javac"), "-cp", str(config.spark_home / "jars/*"),
                    "-d", str(classes), str(Path(runner.__file__).parent / "RuntimeProbe.java"),
                ]))
                self.assertEqual(self.commands[1], ("package", [
                    str(config.java_home / "bin/jar"), "cf", str(work / "probe.jar"),
                    "-C", str(classes), "za/co/absa/spline/e2e/RuntimeProbe.class",
                ]))
                probe = self.commands[2][1]
                self.assertEqual(probe[-3:], ["--class", "za.co.absa.spline.e2e.RuntimeProbe", str(work / "probe.jar")])
                self.assertEqual("--add-opens" in probe[probe.index("--driver-java-options") + 1], major == 17)
                self.assertEqual([name for name, _ in self.commands], ["compile", "package", "probe", "spark-pi"])
                self.assertEqual(values, self.runtime)
                self.assertEqual(json.loads((root / "preflight/versions.json").read_text()), self.runtime)

    def test_probe_runtime_mismatch_or_missing_fields_stops_before_stock_job(self) -> None:
        runtime = self.runtime.copy()
        for key, value in (
            ("SPARK", "3.4.10"), ("SCALA", "2.12.99"), ("JAVA_SPEC", "11"),
            ("PROCESSORS", "4"), ("HADOOP", None),
        ):
            with self.subTest(key=key):
                self.runtime = runtime.copy()
                if value is None:
                    del self.runtime[key]
                else:
                    self.runtime[key] = value
                self.commands.clear()
                root = self.root / key
                with patch("run.launch", side_effect=self._launch), self.assertRaisesRegex(
                    ValueError, "Probed runtime does not match",
                ):
                    preflight(self.config, root, 7)
                self.assertEqual([name for name, _ in self.commands], ["compile", "package", "probe"])
                self.assertFalse((root / "preflight/versions.json").exists())

    def test_nonzero_exit_or_timeout_stops_at_failing_preflight_stage(self) -> None:
        stages = ["compile", "package", "probe", "spark-pi"]
        for index, stage in enumerate(stages):
            for exit_code, timed_out in ((1, False), (0, True)):
                with self.subTest(stage=stage, exit_code=exit_code, timed_out=timed_out):
                    self.commands.clear()
                    self.outcomes = {stage: (exit_code, timed_out)}
                    root = self.root / f"{stage}-{timed_out}"
                    message = "Stock Spark job failed" if stage == "spark-pi" else f"Runtime preflight {stage} failed"
                    with patch("run.launch", side_effect=self._launch), self.assertRaisesRegex(ValueError, message):
                        preflight(self.config, root, 7)
                    self.assertEqual([name for name, _ in self.commands], stages[:index + 1])
                    self.assertFalse((root / "preflight/versions.json").exists())

    def test_examples_missing_selected_main_classes_prevents_process_launch(self) -> None:
        with zipfile.ZipFile(self.config.examples, "w"):
            pass
        root = self.root / "missing-main"
        with patch("run.launch") as execute, self.assertRaisesRegex(ValueError, "missing selected main classes"):
            preflight(self.config, root, 7)
        execute.assert_not_called()

    def test_interruption_retains_completed_slot_and_remaining_slot_accounting(self) -> None:
        output = self.root / "results"
        apps = ["UnionJob", "JavaExampleJob"]
        failed = {"app": "UnionJob", "verdict": "FAIL", "application_status": "FAIL", "reason": "Dummy failure"}
        with (
            patch("run.preflight", return_value=self.runtime),
            patch("run.run_app", side_effect=[failed, KeyboardInterrupt]),
            self.assertRaises(KeyboardInterrupt),
        ):
            run_suite([self.config], output, apps, 7)
        results = json.loads((output / "results.json").read_text())
        self.assertEqual(results["schema_version"], 1)
        self.assertEqual(results["configurations"][0]["slots"], [
            failed, {"app": "JavaExampleJob", "verdict": "BLOCKED", "reason": "Not executed"},
        ])
        self.assertEqual(json.loads((output / "dummy/runs/UnionJob/result.json").read_text()), failed)

    def test_configurations_run_concurrently_and_keep_configured_result_order(self) -> None:
        configs = [replace(self.config, id=name) for name in ("first", "second", "third")]
        together = threading.Barrier(len(configs))

        def run_app(config: Configuration, app: str, *unused: object) -> dict:
            together.wait(timeout=10)  # breaks unless every configuration is running at once
            return {"app": app, "verdict": "PASS", "configuration": config.id}

        with patch("run.preflight", return_value=self.runtime), patch("run.run_app", side_effect=run_app):
            results = run_suite(configs, self.root / "results", ["UnionJob", "JavaExampleJob"], 7, workers=3)
        self.assertEqual(results, json.loads((self.root / "results/results.json").read_text()))
        for config, record in zip(configs, results["configurations"], strict=True):
            self.assertEqual(record["id"], config.id)
            self.assertEqual(record["runtime"], self.runtime)
            self.assertTrue(record["artifacts_unchanged"])
            self.assertEqual(record["slots"], [
                {"app": app, "verdict": "PASS", "configuration": config.id} for app in ("UnionJob", "JavaExampleJob")
            ])

    def test_single_worker_runs_configurations_one_at_a_time(self) -> None:
        configs = [replace(self.config, id=name) for name in ("first", "second")]
        running: list[str] = []
        overlaps: list[list[str]] = []

        def run_app(config: Configuration, app: str, *unused: object) -> dict:
            running.append(config.id)
            time.sleep(0.05)
            overlaps.append(list(running))
            running.remove(config.id)
            return {"app": app, "verdict": "PASS"}

        with patch("run.preflight", return_value=self.runtime), patch("run.run_app", side_effect=run_app):
            run_suite(configs, self.root / "results", ["UnionJob"], 7)
        self.assertEqual(overlaps, [["first"], ["second"]])

    def test_interruption_terminates_processes_of_concurrent_configurations(self) -> None:
        configs = [replace(self.config, id=name) for name in ("first", "second")]
        attempt = self.root / "attempt"

        def interrupted_preflight(config: Configuration, *unused: object) -> dict:
            if config.id == "second":
                launch(config, attempt, [sys.executable, "-c", "import time; time.sleep(60)"], self.root / "work", 60)
            deadline = time.monotonic() + 10
            while not (attempt / "process.json").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            raise KeyboardInterrupt

        started = time.monotonic()
        with patch("run.preflight", side_effect=interrupted_preflight), self.assertRaises(KeyboardInterrupt):
            run_suite(configs, self.root / "results", ["UnionJob"], 7, workers=2)
        self.assertLess(time.monotonic() - started, 30)
        pid = json.loads((attempt / "process.json").read_text())["pid"]
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)
        self.assertFalse((attempt / "process-result.json").exists())
        self.assertFalse(runner.STOPPING.is_set())
        results = json.loads((self.root / "results/results.json").read_text())
        self.assertEqual(
            [record["slots"] for record in results["configurations"]],
            [[{"app": "UnionJob", "verdict": "BLOCKED", "reason": "Not executed"}]] * 2,
        )

    def test_interruption_while_submitting_configurations_stops_those_already_started(self) -> None:
        configs = [replace(self.config, id=name) for name in ("first", "second")]
        submit = ThreadPoolExecutor.submit
        told_to_stop: list[bool] = []
        finished = threading.Event()

        def interrupted_submit(executor: ThreadPoolExecutor, task: object, config: Configuration, record: dict) -> Future:
            if config.id == "second":
                raise KeyboardInterrupt
            return submit(executor, task, config, record)

        def preflight_until_told_to_stop(*unused: object) -> dict:
            told_to_stop.append(runner.STOPPING.wait(timeout=5))
            finished.set()
            return self.runtime

        with patch.object(ThreadPoolExecutor, "submit", interrupted_submit), \
                patch("run.preflight", side_effect=preflight_until_told_to_stop), \
                patch("run.run_app", return_value={"app": "UnionJob", "verdict": "PASS"}), \
                self.assertRaises(KeyboardInterrupt):
            run_suite(configs, self.root / "results", ["UnionJob"], 7, workers=2)
        self.assertTrue(finished.is_set())
        self.assertEqual(told_to_stop, [True])
        self.assertFalse(runner.STOPPING.is_set())

    def test_interactive_run_renders_progress_bars_and_reports_only_failures(self) -> None:
        configs = [replace(self.config, id=name) for name in ("first", "second", "third")]
        output = io.StringIO()
        self.enterContext(patch.dict(os.environ, {"TERM": "xterm"}))  # the caller's terminal must not alter the rendering
        console = RichConsole(file=output, force_terminal=True, width=120, color_system="standard", no_color=False)
        red, yellow, green = "\x1b[31m", "\x1b[33m", "\x1b[32m"

        def run_app(config: Configuration, app: str, *unused: object) -> dict:
            if app == "JavaExampleJob" and config.id != "first":
                return {"app": app, "verdict": "FAIL" if config.id == "second" else "BLOCKED"}
            return {"app": app, "verdict": "PASS"}

        with patch("run.Console", return_value=console), patch("run.sys.stderr.isatty", return_value=True), \
                patch("run.preflight", return_value=self.runtime), patch("run.run_app", side_effect=run_app):
            run_suite(configs, self.root / "results", ["UnionJob", "JavaExampleJob"], 7, workers=2)
        rendered = output.getvalue()
        self.assertIn("TOTAL · 0 of 3 configurations done", rendered)
        self.assertIn("━", rendered)
        plain = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", rendered)
        self.assertRegex(plain, r"(first|second|third) +· \S+ +━+ +\d/2 [\d:]+\s+\S TOTAL · ")
        self.assertRegex(plain, r"TOTAL · 3 of 3 configurations done ━+ 6/6 [\d:]+ *\n\n$")
        self.assertIn(f"{green}  first  · done: 2 PASS", rendered)
        self.assertIn(f"{red}  second · JavaExampleJob: FAIL", rendered)
        self.assertIn(f"{red}  second · done: 1 PASS, 1 FAIL", rendered)
        self.assertIn(f"{yellow}  third  · JavaExampleJob: BLOCKED", rendered)
        self.assertIn(f"{yellow}  third  · done: 1 PASS, 1 BLOCKED", rendered)
        self.assertNotIn("UnionJob: PASS", rendered)
        self.assertNotIn("starting", rendered)

    def test_result_summary_lays_out_counts_and_greys_out_outcomes_that_did_not_occur(self) -> None:
        def record(*verdicts: str, unchanged: bool = True) -> dict:
            return {"slots": [{"verdict": verdict} for verdict in verdicts], "artifacts_unchanged": unchanged}

        def coloured(summary: Text) -> list[tuple[str, str]]:
            return [(summary.plain[span.start:span.end].strip(), str(span.style)) for span in summary.spans]

        mixed = result_summary({"configurations": [
            record("PASS", "FAIL"), record("BLOCKED", "BLOCKED"), *(record("PASS", "PASS") for _ in range(10)),
        ]})
        self.assertEqual(mixed.plain, "\n".join((
            "Result:",
            "  10 configurations PASSED",
            "   2 configurations FAILED",
            "of which:",
            "  21 tests PASSED",
            "   1 test FAILED",
            "   2 tests BLOCKED",
            "",
            "Verdict: FAILED",
        )))
        self.assertEqual(coloured(mixed), [
            ("Result:", "bold"), ("PASSED", "green"), ("FAILED", "red"),
            ("of which:", "bold"), ("PASSED", "green"), ("FAILED", "red"), ("BLOCKED", "yellow"),
            ("Verdict:", "bold"), ("FAILED", "bold red"),
        ])
        passed = result_summary({"configurations": [record("PASS", "PASS")]})
        self.assertEqual(passed.plain.splitlines()[1:3], ["  1 configuration PASSED", "  0 configurations FAILED"])
        self.assertEqual(passed.plain.splitlines()[-4:], ["  0 tests FAILED", "  0 tests BLOCKED", "", "Verdict: PASSED"])
        self.assertEqual(coloured(passed), [
            ("Result:", "bold"), ("PASSED", "green"), ("FAILED", "grey62"),
            ("of which:", "bold"), ("PASSED", "green"), ("FAILED", "grey62"), ("BLOCKED", "grey62"),
            ("Verdict:", "bold"), ("PASSED", "bold green"),
        ])
        blocked = result_summary({"configurations": [record("PASS", "BLOCKED")]})
        self.assertEqual(coloured(blocked)[-1], ("FAILED", "bold red"))
        changed = result_summary({"configurations": [record("PASS", unchanged=False), record("PASS")]})
        self.assertIn("  1 configuration FAILED\n", changed.plain)
        self.assertIn("  0 tests FAILED\n", changed.plain)
        self.assertIn(("Supplied JARs changed during 1 of the failed configurations", "red"), coloured(changed))
        self.assertTrue(changed.plain.endswith("\nVerdict: FAILED"))

    def _launch(
        self, config: Configuration, directory: Path, command: list[str], work: Path, timeout: int,
    ) -> dict:
        self.commands.append((directory.name, command))
        directory.mkdir(parents=True)
        stdout = ""
        if directory.name == "probe":
            stdout = "dummy log\nSPARK=dummy-old\n"
            stdout += "\n".join(f"{key}={value}" for key, value in self.runtime.items()) + "\nUNKNOWN=ignored\n"
        elif directory.name == "spark-pi":
            stdout = "Pi is roughly 3.14"
        (directory / "stdout.log").write_text(stdout, encoding="utf-8")
        exit_code, timed_out = self.outcomes.get(directory.name, (0, False))
        return {"exit_code": exit_code, "timed_out": timed_out}


if __name__ == "__main__":
    unittest.main()
