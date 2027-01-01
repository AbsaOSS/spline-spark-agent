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
import os
import shlex
import sys
import tempfile
import time
import unittest
import urllib.error
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from discover import discover, select_binaries
from lineage import parse_entities, summarize, validate_capture
from report import collect_results, generate_report
from run import Configuration, launch, load_configurations, run_app, run_suite, save, spark_command
from workloads import create_fixtures
import run as runner


def configuration(root: Path, major: int) -> Configuration:
    return Configuration(
        id="dummy", spark_version="3.5.10", java_major=major, spark_home=root / "spark",
        java_home=root / "java", bundle=root / "spark-3.5-spline-agent-bundle_2.13-1.0.jar",
        examples=root / "examples_2.13-1.0.jar",
    )


def capture_log(plan: dict, events: list[dict]) -> str:
    return (
        "Spline successfully initialized. Spark Lineage tracking is ENABLED.\n"
        + "ExecutionPlan (apiVersion: 1.2):\n" + json.dumps(plan) + "\n"
        + "\n".join("ExecutionEvent (apiVersion: 1.2):\n" + json.dumps(event) for event in events)
    )


class LineageTests(unittest.TestCase):
    def test_pretty_json_mixed_with_logs_and_repeated_read_sources(self) -> None:
        source = {"id": "r", "inputSources": ["file:/dummy.csv"]}
        plan = {
            "id": "p", "operations": {"write": {"id": "w", "outputSource": "file:/out", "childIds": ["r"]},
                                      "reads": [source], "other": []},
        }
        payload = json.dumps(plan, indent=2)
        text = f"log\nExecutionPlan (apiVersion: 1.2):\n{payload}\nnoise\n"
        text += 'ExecutionEvent (apiVersion: 1.2):\n{"planId":"p"}\nlast log'
        entities, errors = parse_entities(text)
        metrics = summarize(entities, errors)
        self.assertEqual(metrics["anomalies"], [])
        self.assertEqual((metrics["plans"], metrics["matched_events"]), (1, 1))
        self.assertEqual(text[entities[0]["payload_offset"]:entities[0]["payload_end"]], payload)

    def test_bad_entities_do_not_hide_later_records(self) -> None:
        for payload in ("{}", "[]", '{"id":', "{garbled}"):
            with self.subTest(payload=payload):
                text = f"ExecutionPlan (apiVersion: 1.2):\n{payload}\n"
                text += 'ExecutionEvent (apiVersion: 1.2):\n{"planId":"missing"}'
                entities, errors = parse_entities(text)
                self.assertEqual(len(errors), 1)
                self.assertEqual(len(entities), 1)
                self.assertEqual(summarize(entities, errors)["matched_events"], 0)

    def test_malformed_plan_and_failed_event_are_anomalies_not_crashes(self) -> None:
        text = 'ExecutionPlan (apiVersion: 1.2):\n{"id":"p","operations":{"reads":null}}\n'
        text += 'ExecutionEvent (apiVersion: 1.2):\n{"planId":"p","error":{"message":"dummy"}}'
        entities, errors = parse_entities(text)
        metrics = summarize(entities, errors)
        self.assertEqual(metrics["matched_events"], 0)
        self.assertTrue(any("Malformed" in item for item in metrics["anomalies"]))

    def test_missing_plan_id_cannot_be_a_successful_correlation(self) -> None:
        entities, errors = parse_entities(
            'ExecutionPlan (apiVersion: 1.2):\n{"operations":{}}\n'
            'ExecutionEvent (apiVersion: 1.2):\n{"timestamp":1}'
        )
        self.assertEqual(summarize(entities, errors)["matched_events"], 0)

    def test_non_string_event_reference_is_an_anomaly(self) -> None:
        entities, errors = parse_entities('ExecutionEvent (apiVersion: 1.2):\n{"planId":[]}')
        self.assertIn("Unmatched or unsuccessful execution event", summarize(entities, errors)["anomalies"])

    def test_dangling_operation_reference_is_rejected(self) -> None:
        entities, errors = parse_entities(
            'ExecutionPlan (apiVersion: 1.2):\n'
            '{"id":"p","operations":{"write":{"id":"w","outputSource":"file:/out","childIds":["absent"]}}}'
        )
        self.assertIn("Dangling immediate operation reference", summarize(entities, errors)["anomalies"])

    def test_zero_exit_and_success_marker_cannot_hide_disabled_lineage(self) -> None:
        log = capture_log(
            {"id": "p", "operations": {"write": {"id": "w", "outputSource": "dummy://out"}}},
            [{"planId": "p"}],
        ) + "\nSpline initialization failed! Spark Lineage tracking is DISABLED.\nTemplate evaluation failed"
        entities, errors = parse_entities(log)
        failures, warnings = validate_capture(summarize(entities, errors), log)
        self.assertTrue(any("failure" in failure for failure in failures))
        self.assertEqual(len(warnings), 1)

    def test_valid_structure_does_not_require_example_metadata_or_existing_paths(self) -> None:
        log = capture_log({
            "id": "p", "systemInfo": {"version": "dummy"},
            "operations": {
                "write": {"id": "w", "outputSource": "dummy://uncreated/output", "append": True,
                          "childIds": ["r"], "extra": {"destinationType": "dummy"}},
                "reads": [{"id": "r", "inputSources": ["dummy://uncreated/input"],
                           "extra": {"sourceType": "dummy"}}],
                "other": [{"id": "o", "name": "DummyOperation"}],
            },
            "extra": {"dummy": "\ufffd" + "x" * 10001},
        }, [{"planId": "p"}])
        entities, errors = parse_entities(log)
        failures, warnings = validate_capture(summarize(entities, errors), log)
        self.assertEqual(failures, [])
        self.assertEqual(warnings, [])

    def test_empty_capture_cannot_pass_with_successful_initialization(self) -> None:
        log = "Spline successfully initialized. Spark Lineage tracking is ENABLED."
        entities, errors = parse_entities(log)
        failures, _ = validate_capture(summarize(entities, errors), log)
        self.assertIn("No captured execution plans", failures)

    def test_capture_requires_complete_successful_event_accounting(self) -> None:
        plan = {"id": "p", "operations": {"write": {"id": "w", "outputSource": "dummy://out"}}}
        for events in (
            [], [{"planId": "absent"}], [{"planId": "p", "error": {"message": "dummy"}}],
            [{"planId": "p"}, {"planId": "p"}],
        ):
            with self.subTest(events=events):
                log = capture_log(plan, events)
                entities, errors = parse_entities(log)
                failures, _ = validate_capture(summarize(entities, errors), log)
                self.assertTrue(failures)
                self.assertIn("Unexpected plan/event accounting", failures)


class RunnerTests(unittest.TestCase):
    def test_relative_paths_and_scala_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "config.json"
            entry = {
                "id": "dummy", "spark_version": "3.5.10", "java_major": 17,
                "spark_home": "spark", "java_home": "java",
                "bundle": "spark-3.5-spline-agent-bundle_2.13-1.0.jar", "examples": "examples_2.13-1.0.jar",
            }
            save(path, {"configurations": [entry]})
            self.assertEqual(load_configurations(path)[0].spark_home, (root / "spark").resolve())
            entry["examples"] = "examples_2.12-1.0.jar"
            save(path, {"configurations": [entry]})
            with self.assertRaisesRegex(ValueError, "does not match"):
                load_configurations(path)

    def test_invalid_configuration_entries_and_duplicate_ids_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "config.json"
            entry = {
                "id": "dummy", "spark_version": "3.5.10", "java_major": 17,
                "spark_home": "spark", "java_home": "java",
                "bundle": "spark-3.5-spline-agent-bundle_2.13-1.0.jar", "examples": "examples_2.13-1.0.jar",
            }
            for change, message in (
                ({"id": "../dummy"}, "Invalid bundle name or configuration ID"),
                ({"bundle": "dummy.jar"}, "Invalid bundle name or configuration ID"),
                ({"bundle": "spark-3.5-spline-agent-bundle_2.13-1.0+build.jar"}, "Invalid bundle name or configuration ID"),
                ({"id": "results.json"}, "reserved for evidence files"),
                ({"id": "Fixtures"}, "reserved for evidence files"),
                ({"spark_version": "3.4.10"}, "Spark patch does not match bundle minor"),
                ({"spark_version": "3.5"}, "Spark patch does not match bundle minor"),
                ({"java_major": 21}, "supported Java LTS"),
            ):
                with self.subTest(change=change):
                    save(path, {"configurations": [{**entry, **change}]})
                    with self.assertRaisesRegex(ValueError, message):
                        load_configurations(path)
            for entries in ([], [entry, entry]):
                with self.subTest(entries=entries):
                    save(path, {"configurations": entries})
                    with self.assertRaisesRegex(ValueError, "at least one configuration with unique IDs"):
                        load_configurations(path)

    def test_preflight_failure_preserves_every_selected_slot(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            results = run_suite([configuration(root, 17)], root / "result", ["Example1SuccessJob", "Example2Job"], 1)
            slots = results["configurations"][0]["slots"]
            self.assertEqual([slot["verdict"] for slot in slots], ["BLOCKED", "BLOCKED"])
            config = configuration(root, 17)
            output = root / "result"
            with self.assertRaises(FileExistsError):
                run_suite([config], output, ["Example1SuccessJob"], 1)

    def test_launch_isolated_environment_and_immutable_attempt(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            args = [sys.executable, "-c", "import os; print(os.environ.get('DUMMY_UNRELATED', 'absent'))"]
            with patch.dict(os.environ, {"DUMMY_UNRELATED": "dummy"}):
                result = launch(configuration(root, 17), root / "attempt", args, root / "work", 10)
            self.assertEqual(result["exit_code"], 0)
            self.assertEqual((root / "attempt/stdout.log").read_text().strip(), "absent")
            config = configuration(root, 17)
            attempt = root / "attempt"
            work = root / "work"
            with self.assertRaises(ValueError):
                launch(config, attempt, args, work, 10)

    def test_interruption_preserves_unstarted_configurations(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = configuration(root, 17)
            second = replace(first, id="second")
            with patch("run.preflight", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    run_suite([first, second], root / "output", ["UnionJob"], 1)
            results = json.loads((root / "output/results.json").read_text())
            self.assertEqual(len(results["configurations"]), 2)
            self.assertEqual(results["configurations"][1]["slots"][0]["reason"], "Not executed")

    def test_watchdog_terminates_launched_process(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = launch(
                configuration(root, 17), root / "attempt", [sys.executable, "-c", "import time; time.sleep(30)"],
                root / "work", 1,
            )
            self.assertTrue(result["timed_out"])
            pid = json.loads((root / "attempt/process.json").read_text())["pid"]
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_watchdog_kills_term_resistant_descendant_of_exited_launcher(self) -> None:
        descendant = (
            "import signal, sys, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "for _ in range(400):\n"
            "    open(sys.argv[1], 'a').write('.')\n"
            "    time.sleep(0.05)\n"
        )
        launcher = (
            "import subprocess, sys, time\n"
            "subprocess.Popen([sys.executable, '-c', sys.argv[1], sys.argv[2]])\n"
            "time.sleep(30)\n"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            heartbeat = root / "heartbeat"
            with patch.object(runner, "SETTINGS", replace(runner.SETTINGS, process_shutdown_timeout=1)):
                result = launch(
                    configuration(root, 17), root / "attempt",
                    [sys.executable, "-c", launcher, descendant, str(heartbeat)], root / "work", 2,
                )
            self.assertTrue(result["timed_out"])
            beats = heartbeat.stat().st_size
            time.sleep(0.3)
            self.assertEqual(heartbeat.stat().st_size, beats)

    def test_java8_does_not_receive_java17_module_options(self) -> None:
        root = Path("/dummy")
        for major in (8, 17):
            command = spark_command(configuration(root, major), root / "work")
            options = command[command.index("--driver-java-options") + 1]
            self.assertEqual("--add-opens" in options, major == 17)
            self.assertIn("-Djava.io.tmpdir=", options)

    def test_binary_inventory_does_not_invent_scala_variants(self) -> None:
        names = (
            "spark-2.4.8-bin-hadoop2.7.tgz", "spark-2.4.8-bin-without-hadoop.tgz",
            "spark-2.4.8-bin-without-hadoop-scala-2.12.tgz", "spark-2.4.8.tgz",
        )
        html = "".join(f'<a href="{name}">{name}</a>' for name in names)
        self.assertEqual(select_binaries(html, "2.4.8", "2.12"), [])
        self.assertEqual(select_binaries(html, "2.4.8", "2.11"), ["spark-2.4.8-bin-hadoop2.7.tgz"])

    def test_extra_dependency_classpaths_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "config.json"
            entry = {
                "id": "dummy", "spark_version": "3.5.10", "java_major": 17,
                "spark_home": "spark", "java_home": "java",
                "bundle": "spark-3.5-spline-agent-bundle_2.13-1.0.jar", "examples": "examples_2.13-1.0.jar",
            }
            for extra in ({"connectors": {"excel": ["dummy.jar"]}}, {"hadoop_classpath": ["dummy.jar"]}):
                with self.subTest(extra=extra):
                    save(path, {"configurations": [{**entry, **extra}]})
                    with self.assertRaisesRegex(ValueError, "no longer supported"):
                        load_configurations(path)

    def test_selecting_dependent_examples_includes_their_producer(self) -> None:
        root = Path("/dummy")
        results = {"configurations": [{"artifacts_unchanged": True, "slots": []}]}
        with patch("run.load_configurations", return_value=[configuration(root, 17)]), patch("run.run_suite", return_value=results) as submit, patch("report.generate_report"), patch.object(sys, "argv", [
            "run.py", "run", "--config", "/dummy/config.json", "--output", "/dummy/results",
            "--app", "OtherJob", "--app", "MareksJob",
        ]):
            self.assertEqual(runner.main(), 0)
        self.assertEqual(submit.call_args.args[2], ["JansBeerJob", "OtherJob", "MareksJob"])

    def test_dependent_examples_block_when_producer_is_missing_or_failed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for app in ("OtherJob", "MareksJob"):
                for status in (None, "FAIL", "exception"):
                    with self.subTest(app=app, producer=status):
                        attempt = root / f"{app}-{status}"
                        attempt.mkdir()
                        if status:
                            result = {"verdict": "FAIL"} if status == "exception" else {"application_status": status}
                            save(attempt / "runs/JansBeerJob/result.json", result)
                        with patch("run.launch") as submit:
                            result = run_app(configuration(root, 17), app, attempt, root / "fixtures", 1)
                        self.assertEqual(result["verdict"], "BLOCKED")
                        self.assertIn("JansBeerJob", result["reason"])
                        submit.assert_not_called()

    def test_consumer_copies_producer_artifacts_without_validating_contents(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures = root / "fixtures"
            create_fixtures(fixtures)
            producer = root / "runs/JansBeerJob"
            output = producer / "work/data/output/batchWithDependencies/beerConsCtl"
            output.mkdir(parents=True)
            (output / "part-0.parquet").write_bytes(b"synthetic producer artifact")
            save(producer / "result.json", {"application_status": "PASS", "lineage_status": "FAIL", "verdict": "FAIL"})

            def submit(config, directory, command, work, timeout):
                self.assertEqual(
                    (work / "data/output/batchWithDependencies/beerConsCtl/part-0.parquet").read_bytes(),
                    b"synthetic producer artifact",
                )
                (directory / "stdout.log").write_text(capture_log(
                    {"id": "p", "operations": {"write": {"id": "w", "outputSource": "dummy://out"}}},
                    [{"planId": "p"}],
                ))
                (directory / "stderr.log").write_text("")
                return {"exit_code": 0, "timed_out": False}

            with patch("run.launch", side_effect=submit):
                result = run_app(configuration(root, 17), "OtherJob", root, fixtures, 1)
            self.assertEqual(result["verdict"], "PASS")

    def test_runner_uses_process_and_lineage_status_without_reading_results(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixtures = root / "fixtures"
            create_fixtures(fixtures)

            log = capture_log(
                {"id": "p", "operations": {"write": {"id": "w", "outputSource": "dummy://out"}}},
                [{"planId": "p"}],
            )

            def submit(config, directory, command, work, timeout):
                output = work / "data/output/batchWithDependencies/beerConsCtl"
                output.mkdir(parents=True)
                (output / "part-0.parquet").write_bytes(b"not a Parquet file")
                (directory / "stdout.log").write_text(log if has_lineage else "")
                (directory / "stderr.log").write_text("")
                return {"exit_code": exit_code, "timed_out": timed_out}

            for exit_code, timed_out, has_lineage, expected in (
                (0, False, True, "PASS"), (1, False, True, "FAIL"),
                (-15, True, True, "FAIL"), (0, False, False, "FAIL"),
            ):
                attempt = root / f"{exit_code}-{timed_out}-{has_lineage}"
                attempt.mkdir()
                app = "JansBeerJob"
                with self.subTest(exit_code=exit_code, timed_out=timed_out, has_lineage=has_lineage), patch("run.launch", side_effect=submit) as launch_job:
                    result = run_app(configuration(root, 17), app, attempt, fixtures, 1)
                    self.assertEqual(result["verdict"], expected)
                    self.assertEqual(result["lineage_status"], "PASS" if has_lineage else "FAIL")
                    self.assertEqual(result["application_status"], "PASS" if exit_code == 0 and not timed_out else "FAIL")
                    self.assertNotIn("outputs", result)
                    self.assertFalse((attempt / "runs" / app / "output-validation.json").exists())
                    command = launch_job.call_args.args[2]
                    self.assertEqual(
                        command[-3:],
                        ["--class", f"za.co.absa.spline.example.batchWithDependencies.{app}",
                         str(configuration(root, 17).examples)],
                    )
                    self.assertTrue((attempt / "runs" / app / "work/data/input/batchWithDependencies/beerConsum.csv").is_file())

    def test_discovery_uses_current_server_when_latest_patch_is_not_archived(self) -> None:
        archive = "https://archive.apache.org/dist/spark/"
        current = "https://downloads.apache.org/spark/"
        responses = {
            archive: '<a href="spark-3.5.9/">old</a>',
            current: '<a href="spark-3.5.10/">latest</a>',
            archive + "spark-3.5.10/": urllib.error.HTTPError(archive, 404, "Not archived yet", None, None),
            current + "spark-3.5.10/": '<a href="spark-3.5.10-bin-hadoop3-scala2.13.tgz">binary</a>',
        }

        def read(url: str) -> str:
            response = responses[url]
            if isinstance(response, Exception):
                raise response
            return response

        with tempfile.TemporaryDirectory() as temporary:
            dist = Path(temporary)
            (dist / "spark-3.5-spline-agent-bundle_2.13-1.0.jar").touch()
            with patch("discover.read_index", side_effect=read):
                result = discover(dist)
            self.assertEqual(result["distributions"][0]["spark_version"], "3.5.10")
            self.assertTrue(result["distributions"][0]["url"].startswith(current))


class ReportTests(unittest.TestCase):
    def test_cli_keeps_report_with_run_evidence_and_supports_regeneration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            results = {"configurations": [{"artifacts_unchanged": True, "slots": [{"verdict": "PASS"}]}]}
            with patch("run.HERE", root / "dev/e2e"), patch("run.load_configurations", return_value=[configuration(root, 17)]), patch("run.run_suite", return_value=results), patch("report.generate_report") as generate:
                for arguments in (
                    ["run.py", "run", "--config", str(root / "config.json"), "--output", str(root / "evidence")],
                    ["run.py", "report", "--input", str(root / "evidence"), "--output", str(root / "evidence/combined.docx")],
                ):
                    with self.subTest(arguments=arguments), patch.object(sys, "argv", arguments):
                        self.assertEqual(runner.main(), 0)
                        destination = generate.call_args.args[1]
                        self.assertEqual(destination.parent, root / "evidence")
                        self.assertEqual(destination.suffix, ".docx")
                        self.assertEqual(destination.name, "report.docx" if arguments[1] == "run" else "combined.docx")

    def test_report_keeps_failed_retry_and_generates_openable_word_file(self) -> None:
        from docx import Document

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, verdict in (("first", "PASS"), ("second", "FAIL")):
                save(root / name / "results.json", {"configurations": [{
                    "id": "dummy", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                    "slots": [{"app": "UnionJob", "verdict": verdict}],
                }]})
            roots = [root / "first", root / "second"]
            combined = collect_results(roots)
            self.assertEqual(combined["slots"][0]["latest"]["verdict"], "FAIL")
            self.assertEqual(len(combined["slots"][0]["attempts"]), 2)
            report = root / "report.docx"
            generate_report(roots, report)
            paragraphs = [paragraph.text for paragraph in Document(report).paragraphs]
            self.assertIn("UnionJob: FAIL", paragraphs)
            self.assertTrue(any("structural lineage with correlated events" in paragraph for paragraph in paragraphs))
            self.assertTrue(any("historical attempts retain their recorded verdicts" in paragraph for paragraph in paragraphs))
            self.assertTrue(any("dev/e2e/AGENTS.md" in paragraph for paragraph in paragraphs))
            self.assertFalse(any("AI_RECIPE.md" in paragraph for paragraph in paragraphs))
            with self.assertRaisesRegex(ValueError, "already exists"):
                generate_report(roots, report)

    def test_existing_summary_sidecars_are_not_overwritten(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            save(root / "results.json", {"configurations": []})
            for suffix in (".json", ".csv"):
                with self.subTest(suffix=suffix):
                    report = root / f"report-{suffix[1:]}.docx"
                    existing = report.with_suffix(suffix)
                    existing.write_text("dummy retained summary", encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "already exists"):
                        generate_report([root], report)
                    self.assertEqual(existing.read_text(encoding="utf-8"), "dummy retained summary")
                    self.assertFalse(report.exists())
                    other = ".csv" if suffix == ".json" else ".json"
                    self.assertFalse(report.with_suffix(other).exists())

    def test_report_output_must_not_replace_its_summary_sidecars(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            save(root / "results.json", {"configurations": []})
            for name in ("summary.json", "summary.csv", "summary"):
                with self.subTest(name=name), self.assertRaisesRegex(ValueError, "must be a .docx file"):
                    generate_report([root], root / "output" / name)
            self.assertFalse((root / "output").exists())

    def test_interrupted_record_does_not_hide_conflicting_artifact_identities(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, identity in (("first", "dummy-a"), ("interrupted", None), ("rebuilt", "dummy-b")):
                record = {
                    "id": "dummy", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                    "slots": [{"app": "UnionJob", "verdict": "PASS"}],
                }
                if identity:
                    record["identity"] = identity
                save(root / name / "results.json", {"configurations": [record]})
            retried = collect_results([root / "first", root / "interrupted", root / "first"])
            self.assertEqual(len(retried["slots"][0]["attempts"]), 3)
            with self.assertRaisesRegex(ValueError, "reused for different artifacts"):
                collect_results([root / "first", root / "interrupted", root / "rebuilt"])

    def test_report_rejects_reused_configuration_id_with_changed_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in ("first", "second"):
                save(root / name / "results.json", {"configurations": [{
                    "id": "dummy", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10",
                    "scala_binary": "2.13", "identity": name, "slots": [],
                }]})
            with self.assertRaisesRegex(ValueError, "different artifacts"):
                collect_results([root / "first", root / "second"])

    def test_report_renders_a_failed_slot_whose_read_sources_are_malformed(self) -> None:
        from docx import Document

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            plan = {
                "write": {"outputSource": "file:/dummy/output", "append": False, "extra": None},
                "reads": [{"inputSources": None}, {"inputSources": [None, "file:/dummy/input.csv", ""]}, {}],
            }
            save(root / "results.json", {"configurations": [{
                "id": "dummy", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                "slots": [{
                    "app": "UnionJob", "verdict": "FAIL", "failures": ["Empty or malformed read source"],
                    "metrics": {"plan_summaries": [plan]},
                }],
            }]})
            report = root / "report.docx"
            generate_report([root], report)
            paragraphs = [paragraph.text for paragraph in Document(report).paragraphs]
            self.assertIn("Empty or malformed read source", paragraphs)
            self.assertEqual([text for text in paragraphs if text.startswith("Source: ")], ["Source: file:/dummy/input.csv"])
            self.assertTrue(any(text.startswith("Reads: 3 operations, 1 distinct source URI(s).") for text in paragraphs))
            self.assertIn("Not listed: missing or malformed sources of 3 read operation(s).", paragraphs)

    def test_report_compares_sizes_only_of_passing_slots_that_recorded_one(self) -> None:
        from docx import Document

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            recorded = ({"metrics": {"compact_json_bytes": 100}}, {"metrics": {"compact_json_bytes": 300}},
                        {}, {"metrics": None}, {"metrics": {"compact_json_bytes": None}})
            save(root / "results.json", {"configurations": [{
                "id": f"dummy-{number}", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                "slots": [{"app": "UnionJob", "verdict": "PASS", **fields}],
            } for number, fields in enumerate(recorded)]})
            report = root / "report.docx"
            generate_report([root], report)
            paragraphs = [paragraph.text for paragraph in Document(report).paragraphs]
            self.assertIn("UnionJob: 2 passing configurations; compact JSON size range 100-300 bytes.", paragraphs)

    def test_report_formats_commands_as_copyable_code_and_preserves_heading_hierarchy(self) -> None:
        from docx import Document
        from docx.enum.section import WD_ORIENT
        from docx.oxml.ns import qn

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            evidence = root / "evidence"
            command = [
                "/opt/spark path/bin/spark-submit", "--conf", "key=it's a value",
                "--conf", "dummy=$(dummy); `dummy`", "--class", "example.App",
                "/dummy/app.jar", "--dummy-option", "line\nvalue", "",
            ]
            save(evidence / "command.json", {"argv": command})
            save(root / "results.json", {"configurations": [{
                "id": "spark-test", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                "artifacts": {"/dummy/bundle.jar": "abcd"},
                "slots": [{
                    "app": "UnionJob", "verdict": "PASS", "evidence": str(evidence),
                    "metrics": {"compact_json_bytes": 100},
                }],
            }]})
            report = root / "styled.docx"
            with patch("subprocess.Popen") as execute:
                generate_report([root], report)
            execute.assert_not_called()
            document = Document(report)
            code = next(paragraph for paragraph in document.paragraphs if paragraph.style.name == "Code Block")
            self.assertEqual(shlex.split(code.text.replace("\\\n", " ")), command)
            self.assertEqual(code._p.pPr.find(qn("w:shd")).get(qn("w:fill")), "202C3A")
            self.assertEqual(document.styles["Code Block"].font.name, "Courier New")
            self.assertEqual(document.styles["Normal"].font.name, "Arial")
            self.assertEqual(document.sections[0].orientation, WD_ORIENT.PORTRAIT)
            self.assertLess(document.sections[0].page_width, document.sections[0].page_height)
            self.assertTrue(document.styles["Heading 1"].paragraph_format.page_break_before)
            self.assertIsNot(document.styles["Heading 2"].paragraph_format.page_break_before, True)
            headings = {paragraph.text: paragraph.style.name for paragraph in document.paragraphs}
            self.assertEqual(headings["bundle.jar"], "Heading 1")
            self.assertEqual(headings["spark-test"], "Heading 2")
            self.assertEqual(headings["UnionJob: PASS"], "Heading 3")
            self.assertEqual(headings["Command"], "Heading 4")
            paragraphs = {paragraph.text: paragraph for paragraph in document.paragraphs}
            self.assertTrue(paragraphs["UnionJob: PASS"].paragraph_format.page_break_before)
            for title in ("Bundle summary", "Distribution summary"):
                self.assertEqual(paragraphs[title].style.name, "Overview Heading")
                self.assertIs(paragraphs[title].style.paragraph_format.page_break_before, False)
            self.assertIsNone(paragraphs["bundle.jar"].paragraph_format.page_break_before)
            texts = [paragraph.text for paragraph in document.paragraphs]
            appendix_index = texts.index("Appendix: artifact fingerprints")
            self.assertTrue(all(not text.startswith("SHA-256: ") for text in texts[:appendix_index]))
            self.assertIn("SHA-256: abcd", texts[appendix_index:])
            evidence_paragraph = next(paragraph for paragraph in document.paragraphs if paragraph.text.startswith("Evidence: "))
            self.assertEqual(evidence_paragraph.runs[-1].style.name, "Inline Code")

    def test_summary_colors_verdicts_and_warning_counts_without_hiding_blocked(self) -> None:
        from docx import Document
        from docx.oxml.ns import qn

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            save(root / "results.json", {"configurations": [{
                "id": "spark-test", "bundle": "/dummy/bundle.jar", "spark_version": "3.5.10", "scala_binary": "2.13",
                "slots": [
                    {"app": "Clean", "verdict": "PASS", "metrics": {"compact_json_bytes": 100}},
                    {"app": "Warning", "verdict": "PASS", "warnings": ["dummy"], "metrics": {"compact_json_bytes": 100}},
                    {"app": "Failure", "verdict": "FAIL"},
                    {"app": "NotRun", "verdict": "BLOCKED"},
                ],
            }]})
            report = root / "summary.docx"
            generate_report([root], report)
            document = Document(report)

            def fill(cell: object) -> str:
                return cell._tc.tcPr.find(qn("w:shd")).get(qn("w:fill"))

            bundle = document.tables[0].rows[1].cells
            self.assertEqual([cell.text for cell in bundle[2:]], ["2", "1", "1", "1"])
            self.assertEqual([fill(cell) for cell in bundle[2:]], ["D9EEDC", "FFF0C2", "F8DADA", "E3E8ED"])
            table = document.tables[2]
            self.assertEqual(fill(table.rows[1].cells[1]), "D9EEDC")
            self.assertNotEqual(fill(table.rows[1].cells[2]), "FFF0C2")
            self.assertEqual(fill(table.rows[2].cells[2]), "FFF0C2")
            self.assertEqual(fill(table.rows[3].cells[1]), "F8DADA")
            self.assertEqual(fill(table.rows[4].cells[1]), "E3E8ED")
            self.assertEqual(table.rows[4].cells[1].text, "BLOCKED")


if __name__ == "__main__":
    unittest.main()
