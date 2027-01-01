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
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess  # nosec B404
import sys
import threading
import time
import zipfile
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from capacity import execution_workers
from lineage import parse_entities, summarize, validate_capture
from rich.console import Console, RenderableType
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    Task,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
)
from rich.progress_bar import ProgressBar
from rich.table import Column
from rich.text import Text
from settings import SETTINGS
from workloads import APPS, PREREQUISITES, create_fixtures


HERE = Path(__file__).resolve().parent
BUNDLE_NAME = re.compile(r"spark-(\d+\.\d+)-spline-agent-bundle_(\d+\.\d+)-([A-Za-z0-9._-]+)\.jar")
RESULTS_FILENAME = "results.json"
RESERVED_IDS = frozenset({RESULTS_FILENAME, "fixtures", "fixtures.json", "report.docx", "report.json", "report.csv"})
RUNTIME_PROBE_CLASS = "za.co.absa.spline.e2e.RuntimeProbe"
POLL_INTERVAL = 0.2
VERDICT_STYLES = {"FAIL": "red", "BLOCKED": "yellow", "PASS": "green"}  # nosec B105  # most severe first
VERDICT_WORDS = {"FAIL": "FAILED", "BLOCKED": "BLOCKED", "PASS": "PASSED"}  # nosec B105
STOPPING = threading.Event()
JOB_PROCESSORS = 1  # JVM processor cap; it makes the apps' own local[*] a single task thread


class Interrupted(Exception):
    """A launch abandoned because the suite is stopping; its slot stays unexecuted."""


def save(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


@dataclass(frozen=True)
class Configuration:
    id: str
    spark_version: str
    java_major: int
    spark_home: Path
    java_home: Path
    bundle: Path
    examples: Path

    def scala_binary(self) -> str:
        return BUNDLE_NAME.fullmatch(self.bundle.name)[2]

    def artifacts(self) -> list[Path]:
        return [self.bundle, self.examples]


def parse_configuration(entry: dict, directory: Path) -> Configuration:
    paths = {
        key: (directory / Path(entry[key]).expanduser()).resolve()
        for key in ("spark_home", "java_home", "bundle", "examples")
    }
    name = BUNDLE_NAME.fullmatch(paths["bundle"].name)
    if not name or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", entry["id"]):
        raise ValueError("Invalid bundle name or configuration ID")
    if entry["id"].lower() in RESERVED_IDS:
        raise ValueError(f"Configuration ID is reserved for evidence files: {entry['id']}")
    if not re.fullmatch(r"\d+\.\d+\.\d+", entry["spark_version"]) or entry["spark_version"].rsplit(".", 1)[0] != name[1]:
        raise ValueError(f"{entry['id']}: Spark patch does not match bundle minor")
    if paths["examples"].name != f"examples_{name[2]}-{name[3]}.jar":
        raise ValueError(f"{entry['id']}: examples Scala/agent version does not match bundle")
    if entry["java_major"] not in (8, 11, 17):
        raise ValueError("Choose a supported Java LTS major (8, 11, or 17)")
    if any(entry.get("connectors", {}).values()) or entry.get("hadoop_classpath"):
        raise ValueError("Extra connector/Hadoop classpaths are no longer supported; regenerate configuration")
    return Configuration(
        id=entry["id"], spark_version=entry["spark_version"], java_major=entry["java_major"],
        **paths,
    )


def load_configurations(path: Path) -> list[Configuration]:
    content = json.loads(path.read_text(encoding="utf-8"))
    configurations = [parse_configuration(entry, path.parent) for entry in content["configurations"]]
    if not configurations or len({config.id for config in configurations}) != len(configurations):
        raise ValueError("Provide at least one configuration with unique IDs")
    return configurations


def isolated_environment(config: Configuration, work: Path) -> dict[str, str]:
    for name in ("home", "tmp", "conf", "hadoop-conf", "local"):
        (work / name).mkdir(parents=True, exist_ok=True)
    options = shlex.join([f"-XX:ActiveProcessorCount={JOB_PROCESSORS}", f"-Djava.io.tmpdir={work / 'tmp'}"])
    environment = {
        "PATH": f"{config.java_home / 'bin'}:/usr/bin:/bin",
        "JAVA_HOME": str(config.java_home), "SPARK_HOME": str(config.spark_home),
        "HOME": str(work / "home"), "TMPDIR": str(work / "tmp"),
        "SPARK_CONF_DIR": str(work / "conf"), "HADOOP_CONF_DIR": str(work / "hadoop-conf"),
        "SPARK_LOCAL_DIRS": str(work / "local"), "SPARK_LOCAL_IP": "127.0.0.1",
        "SPARK_SUBMIT_OPTS": options, "LANG": "en_US.UTF-8", "TZ": "UTC",
    }
    return environment


def launch(config: Configuration, directory: Path, command: list[str], work: Path, timeout: int) -> dict:
    if STOPPING.is_set():
        raise Interrupted(f"Suite is stopping; not launched: {directory}")
    directory.mkdir(parents=True, exist_ok=True)
    environment = isolated_environment(config, work)
    if (directory / "command.json").exists():
        raise ValueError(f"Attempt already exists: {directory}")
    save(directory / "command.json", {"argv": command, "cwd": str(work), "environment": environment, "timeout_seconds": timeout})
    started = datetime.now(timezone.utc).isoformat()
    before = time.monotonic()
    process: subprocess.Popen | None = None
    timed_out = False
    stopped = False
    error: str | None = None
    try:
        with (directory / "stdout.log").open("wb") as out, (directory / "stderr.log").open("wb") as err:
            process = subprocess.Popen(command, cwd=work, env=environment, stdout=out, stderr=err, start_new_session=True)  # nosec B603
            save(directory / "process.json", {"pid": process.pid, "process_group": process.pid})
            while not (timed_out or stopped):
                try:
                    process.wait(timeout=POLL_INTERVAL)
                    break
                except subprocess.TimeoutExpired:
                    timed_out = time.monotonic() - before >= timeout
                    stopped = STOPPING.is_set()
    except OSError as exception:
        error = f"{type(exception).__name__}: {exception}"
    finally:
        if process is not None:
            deadline = time.monotonic() + SETTINGS.process_shutdown_timeout
            try:
                os.killpg(process.pid, signal.SIGTERM)
                while time.monotonic() < deadline:
                    process.poll()  # reap an exited launcher so only live descendants keep the group
                    os.killpg(process.pid, 0)
                    time.sleep(0.05)
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):  # group is gone (macOS: only zombies remain)
                pass
            process.wait(timeout=SETTINGS.process_shutdown_timeout)
    if stopped:
        raise Interrupted(f"Suite is stopping; terminated: {directory}")
    result = {
        "started": started, "finished": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(time.monotonic() - before, 3), "timed_out": timed_out,
        "exit_code": process.returncode if process is not None else None, "launch_error": error,
    }
    save(directory / "process-result.json", result)
    return result


def spark_command(config: Configuration, work: Path) -> list[str]:
    options = [f"-XX:ActiveProcessorCount={JOB_PROCESSORS}", f"-Djava.io.tmpdir={work / 'tmp'}"]
    if config.java_major >= 17:
        options.append("--add-opens=java.base/sun.net.www.protocol.jar=ALL-UNNAMED")
    command = [
        str(config.spark_home / "bin/spark-submit"), "--master", "local[*]", "--deploy-mode", "client",
        "--driver-memory", "1g", "--driver-java-options", shlex.join(options),
    ]
    for key, value in {
        "spark.driver.host": "localhost", "spark.driver.bindAddress": "127.0.0.1",
        "spark.ui.enabled": "false", "spark.default.parallelism": "2", "spark.sql.shuffle.partitions": "2",
        "spark.sql.warehouse.dir": str(work / "warehouse"), "spark.sql.catalogImplementation": "in-memory",
    }.items():
        command.extend(["--conf", f"{key}={value}"])
    return command


def validate_preflight_artifacts(config: Configuration) -> None:
    for executable in ("java", "javac", "jar"):
        if not (config.java_home / "bin" / executable).is_file():
            raise ValueError(f"JDK executable missing: {executable}")
    if not all(path.is_file() for path in (config.bundle, config.examples)):
        raise ValueError("Bundle/examples JAR missing")
    with zipfile.ZipFile(config.examples) as archive:
        expected = {class_name.replace(".", "/") + ".class" for class_name in APPS.values()}
        if not expected.issubset(archive.namelist()):
            raise ValueError("Examples JAR is missing selected main classes")


def print_step(config: Configuration, step: str) -> None:
    print(f"[{config.id}] {step}", flush=True)


def probe_runtime(
    config: Configuration, directory: Path, work: Path, timeout: int,
    announce: Callable[[Configuration, str], None] = print_step,
) -> dict[str, str]:
    classes = work / "classes"
    classes.mkdir()
    classpath = str(config.spark_home / "jars/*")
    commands = [
        ("compile", [str(config.java_home / "bin/javac"), "-cp", classpath, "-d", str(classes), str(HERE / "RuntimeProbe.java")]),
        ("package", [
            str(config.java_home / "bin/jar"), "cf", str(work / "probe.jar"),
            "-C", str(classes), RUNTIME_PROBE_CLASS.replace(".", "/") + ".class",
        ]),
        ("probe", spark_command(config, work) + ["--class", RUNTIME_PROBE_CLASS, str(work / "probe.jar")]),
    ]
    for name, command in commands:
        announce(config, f"preflight {name}")
        result = launch(config, directory / name, command, work, timeout)
        if result["exit_code"] != 0 or result["timed_out"]:
            raise ValueError(f"Runtime preflight {name} failed; see {directory / name}")
    keys = {"SPARK", "SCALA", "HADOOP", "JAVA_VENDOR", "JAVA_RUNTIME", "JAVA_SPEC", "ARCH", "PROCESSORS"}
    values: dict[str, str] = {}
    for line in (directory / "probe/stdout.log").read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key in keys:
            values[key] = value
    java_spec = "1.8" if config.java_major == 8 else str(config.java_major)
    if (
        not keys.issubset(values) or values["SPARK"] != config.spark_version
        or values["SCALA"].rsplit(".", 1)[0] != config.scala_binary()
        or values["JAVA_SPEC"] != java_spec or values["PROCESSORS"] != str(JOB_PROCESSORS)
    ):
        raise ValueError("Probed runtime does not match requested Spark/Scala/Java/processor cap")
    return values


def preflight(
    config: Configuration, root: Path, timeout: int,
    announce: Callable[[Configuration, str], None] = print_step,
) -> dict:
    directory = root / "preflight"
    work = directory / "work"
    work.mkdir(parents=True)
    validate_preflight_artifacts(config)
    values = probe_runtime(config, directory, work, timeout, announce)
    examples = list((config.spark_home / "examples/jars").glob(f"spark-examples_{config.scala_binary()}-{config.spark_version}.jar"))
    if len(examples) != 1:
        raise ValueError("Stock Spark examples JAR missing or ambiguous")
    result = launch(config, directory / "spark-pi", spark_command(config, work) + [
        "--class", "org.apache.spark.examples.SparkPi", str(examples[0]), "2",
    ], work, timeout)
    if result["exit_code"] != 0 or result["timed_out"] or "Pi is roughly" not in (
        directory / "spark-pi/stdout.log"
    ).read_text(encoding="utf-8"):
        raise ValueError("Stock Spark job failed")
    save(directory / "versions.json", values)
    return values


def run_app(config: Configuration, app: str, root: Path, fixtures: Path, timeout: int) -> dict:
    directory = root / "runs" / app
    work = directory / "work"
    directory.mkdir(parents=True)
    blocked = None
    if app in PREREQUISITES:
        producer_app, source = PREREQUISITES[app]
        producer = root / "runs" / producer_app
        result_path = producer / "result.json"
        if not result_path.exists() or json.loads(result_path.read_text()).get("application_status") != "PASS":
            blocked = f"Same-configuration {producer_app} output unavailable"
        else:
            shutil.copytree(
                producer / "work/data/output" / source,
                work / "data/output" / source,
            )
            save(directory / "prerequisite.json", {"producing_run": str(producer)})
    if blocked:
        return {"app": app, "verdict": "BLOCKED", "application_status": "BLOCKED", "reason": blocked, "evidence": str(directory)}
    shutil.copytree(fixtures, work / "data/input")
    command = spark_command(config, work)
    for key, value in {
        "spark.spline.mode": "ENABLED", "spark.spline.lineageDispatcher": "console",
        "spark.spline.lineageDispatcher.console.stream": "OUT",
    }.items():
        command.extend(["--conf", f"{key}={value}"])
    command.extend(["--jars", str(config.bundle)])
    command.extend(["--class", APPS[app], str(config.examples)])
    process = launch(config, directory, command, work, timeout)
    stdout = (directory / "stdout.log").read_text(encoding="utf-8", errors="replace")
    stderr = (directory / "stderr.log").read_text(encoding="utf-8", errors="replace")
    entities, errors = parse_entities(stdout)
    index = []
    for number, entity in enumerate(entities, 1):
        path = directory / "lineage" / f"{number:03d}-{entity['kind']}.json"
        save(path, entity["payload"])
        index.append({**{key: value for key, value in entity.items() if key != "payload"}, "path": str(path)})
    save(directory / "lineage-index.json", {"entities": index, "errors": errors})
    metrics = summarize(entities, errors)
    failures, warnings = validate_capture(metrics, stdout + "\n" + stderr)
    application_passed = process["exit_code"] == 0 and not process["timed_out"]
    save(directory / "metrics.json", metrics)
    return {
        "app": app, "verdict": "PASS" if application_passed and not failures else "FAIL",
        "application_status": "PASS" if application_passed else "FAIL", "lineage_status": "FAIL" if failures else "PASS",
        "evidence": str(directory), "process": process, "metrics": metrics,
        "failures": failures, "warnings": warnings,
    }


class _SuiteBarColumn(BarColumn):
    """Draw the suite total in its own colour so it stands out from the configurations."""

    def render(self, task: Task) -> ProgressBar:
        bar = super().render(task)
        if task.fields.get("suite_total"):
            bar.complete_style = "dodger_blue1"
        return bar


class _TotalLastProgress(Progress):
    """Render the first task, the suite total, below the running configurations and a blank line."""

    def get_renderables(self) -> Iterable[RenderableType]:
        tasks = self.tasks
        yield self.make_tasks_table(tasks[1:])
        if tasks:
            yield Text()
            yield self.make_tasks_table(tasks[:1])  # its own table, so its bar starts right after its title


class SuiteProgress:
    """Show a bar per running configuration and a total on a terminal; print plain lines elsewhere."""

    def __init__(self, configurations: list[Configuration], apps: int) -> None:
        """Size the display for the configurations and the number of apps that each of them runs."""
        self._interactive = sys.stderr.isatty()
        self._configurations = len(configurations)
        self._id_width = max((len(config.id) for config in configurations), default=0)
        self._apps = apps
        self._done = 0
        self._lock = threading.Lock()
        self._progress = _TotalLastProgress(
            SpinnerColumn(),
            TextColumn("{task.description}"),
            _SuiteBarColumn(bar_width=None),
            MofNCompleteColumn(table_column=Column(justify="right")),
            TimeElapsedColumn(),
            console=Console(stderr=True),
            disable=not self._interactive,
        )
        self._total = self._progress.add_task(self._total_label(), total=len(configurations) * apps, suite_total=True)
        self._tasks: dict[str, TaskID] = {}

    def __enter__(self) -> "SuiteProgress":
        """Start the live display on a terminal."""
        if self._interactive:
            self._progress.start()
        return self

    def __exit__(self, *exception: object) -> None:
        """Stop the live display, leaving a blank line after it."""
        if self._interactive:  # a stopped rich display would add a blank line to redirected output
            self._progress.stop()
            self._progress.console.print()

    def begin(self, config: Configuration) -> None:
        self._tasks[config.id] = self._progress.add_task(self._label(config, "preflighting"), total=self._apps)

    def step(self, config: Configuration, step: str) -> None:
        if not self._interactive:
            self._line(config, step)

    def starting(self, config: Configuration, app: str) -> None:
        self._progress.update(self._tasks[config.id], description=self._label(config, app))
        if not self._interactive:
            self._line(config, f"{app}: starting")

    def verdict(self, config: Configuration, app: str, verdict: str) -> None:
        self._progress.advance(self._tasks[config.id])
        self._progress.advance(self._total)
        if not self._interactive or verdict != "PASS":
            self._line(config, f"{app}: {verdict}", VERDICT_STYLES[verdict])

    def finished(self, config: Configuration, slots: list[dict]) -> None:
        self._progress.remove_task(self._tasks.pop(config.id))
        with self._lock:
            self._done += 1
            self._progress.update(self._total, description=self._total_label())
        if self._interactive:
            verdicts = Counter(slot["verdict"] for slot in slots)
            summary = ", ".join(f"{count} {verdict}" for verdict, count in verdicts.items())
            worst = next(verdict for verdict in VERDICT_STYLES if verdict in verdicts)
            self._line(config, f"done: {summary}", VERDICT_STYLES[worst])

    def _total_label(self) -> str:
        return f"[bold]TOTAL · {self._done} of {self._configurations} configurations done[/bold]"

    def _label(self, config: Configuration, text: str) -> str:
        return f"{config.id:<{self._id_width}} · {text}"  # padded so the separators of all configurations line up

    def _line(self, config: Configuration, message: str, style: str | None = None) -> None:
        if self._interactive:  # laid out like the bars below it: spinner column, configuration, separator
            self._progress.console.print("  " + self._label(config, message), style=style, markup=False, highlight=False)
        else:
            sys.stdout.write(f"[{config.id}] {message}\n")  # one write keeps concurrent lines whole
            sys.stdout.flush()


def run_suite(
    configurations: list[Configuration], output: Path, apps: list[str], timeout: int, workers: int = 1,
) -> dict:
    output.mkdir(parents=True, exist_ok=False)
    results: dict = {
        "schema_version": 1, "created": datetime.now(timezone.utc).isoformat(),
        "configurations": [{
            "id": config.id, "bundle": str(config.bundle), "spark_version": config.spark_version,
            "scala_binary": config.scala_binary(),
            "slots": [{"app": app, "verdict": "BLOCKED", "reason": "Not executed"} for app in apps],
        } for config in configurations],
    }
    save(output / RESULTS_FILENAME, results)
    fixtures = output / "fixtures"
    create_fixtures(fixtures)
    save(output / "fixtures.json", {
        str(path.relative_to(fixtures)): sha256(path) for path in fixtures.rglob("*") if path.is_file()
    })
    lock = threading.Lock()  # guards results and its file; workers own disjoint configuration directories
    progress = SuiteProgress(configurations, len(apps))

    def run_configuration(config: Configuration, record: dict) -> None:
        root = output / config.id
        progress.begin(config)
        artifacts = {str(path): sha256(path) for path in config.artifacts() if path.is_file()}
        manifest = {
            "configuration": {**config.__dict__, "spark_home": str(config.spark_home), "java_home": str(config.java_home),
                              "bundle": str(config.bundle), "examples": str(config.examples)},
            "artifacts": artifacts, "apps": apps,
        }
        with lock:
            record["identity"] = hashlib.sha256(json.dumps(
                {"configuration": manifest["configuration"], "artifacts": artifacts}, sort_keys=True,
            ).encode()).hexdigest()
            record["artifacts"] = artifacts
        save(root / "manifest.json", manifest)
        try:
            runtime = preflight(config, root, timeout, progress.step)
            with lock:
                record["runtime"] = runtime
        except (ValueError, OSError, subprocess.SubprocessError, zipfile.BadZipFile) as error:
            with lock:
                record["preflight_failure"] = str(error)
        for index, app in enumerate(apps):
            progress.starting(config, app)
            if "preflight_failure" in record:
                result = {"app": app, "verdict": "BLOCKED", "reason": record["preflight_failure"]}
            else:
                try:
                    result = run_app(config, app, root, fixtures, timeout)
                except (ValueError, OSError, KeyError, TypeError) as error:
                    result = {"app": app, "verdict": "FAIL", "application_status": "FAIL", "reason": str(error)}
            save(root / "runs" / app / "result.json", result)
            with lock:
                record["slots"][index] = result
                save(output / RESULTS_FILENAME, results)
            progress.verdict(config, app, result["verdict"])
        unchanged = all(Path(path).is_file() and sha256(Path(path)) == digest for path, digest in artifacts.items())
        with lock:
            record["artifacts_unchanged"] = unchanged
            save(output / RESULTS_FILENAME, results)
        progress.finished(config, record["slots"])

    with progress:
        executor = ThreadPoolExecutor(max_workers=workers)
        try:
            futures = [
                executor.submit(run_configuration, config, record)
                for config, record in zip(configurations, results["configurations"])
            ]
            for future in as_completed(futures):
                future.result()
        except BaseException:
            STOPPING.set()  # Spark runs in its own sessions, so workers must terminate what they launched
            raise
        finally:
            executor.shutdown(wait=True, cancel_futures=True)
            STOPPING.clear()  # skipped if the wait is interrupted again, so workers keep stopping
    return results


def result_summary(results: dict) -> Text:
    """Lay out a finished suite's counts and overall verdict, greying out the outcomes that did not occur."""
    records = results["configurations"]
    verdicts = Counter(slot["verdict"] for record in records for slot in record["slots"])
    changed = sum(not record["artifacts_unchanged"] for record in records)
    passed = sum(
        record["artifacts_unchanged"] and all(slot["verdict"] == "PASS" for slot in record["slots"])
        for record in records
    )
    sections = (
        ("Result:", "configuration", {"PASS": passed, "FAIL": len(records) - passed}),
        ("of which:", "test", {verdict: verdicts[verdict] for verdict in ("PASS", "FAIL", "BLOCKED")}),
    )
    width = 2 + max(len(str(count)) for _, _, counts in sections for count in counts.values())
    summary = Text()
    for heading, noun, counts in sections:
        summary.append(heading, style="bold")
        summary.append("\n")
        for verdict, count in counts.items():
            summary.append(f"{count:>{width}} {noun}{'' if count == 1 else 's'} ")
            summary.append(VERDICT_WORDS[verdict], style=VERDICT_STYLES[verdict] if count else "grey62")
            summary.append("\n")
    if changed:
        summary.append(f"Supplied JARs changed during {changed} of the failed configurations\n", style="red")
    overall = "PASS" if passed == len(records) else "FAIL"
    summary.append("\nVerdict: ", style="bold")
    summary.append(VERDICT_WORDS[overall], style=f"bold {VERDICT_STYLES[overall]}")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Real Spark bundle smoke testing; see README.md and AGENTS.md.")
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run", help="Run configured distributions into a fresh evidence directory")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--id", action="append", dest="ids")
    run.add_argument("--app", action="append", choices=APPS)
    run.add_argument("--timeout", type=int, default=SETTINGS.job_timeout, help="Watchdog seconds per process")
    run.add_argument("--workers", type=int, help="Configurations run at once (default: sized to this host)")
    report = commands.add_parser("report", help="Regenerate/combine reports without running Spark")
    report.add_argument("--input", type=Path, action="append", required=True, help="Evidence root containing results.json")
    report.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "report":
        from report import generate_report
        generate_report([path.resolve() for path in args.input], args.output.resolve())
        return 0
    configurations = load_configurations(args.config.resolve())
    if args.ids:
        if set(args.ids) - {config.id for config in configurations}:
            parser.error("Unknown configuration ID")
        configurations = [config for config in configurations if config.id in args.ids]
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    workers = execution_workers(SETTINGS.execution_max_parallelism)[0] if args.workers is None else args.workers
    if workers <= 0:
        parser.error("--workers must be positive")
    selected = set(args.app or APPS)
    pending = list(selected)
    while pending:
        app = pending.pop()
        if app in PREREQUISITES and PREREQUISITES[app][0] not in selected:
            producer = PREREQUISITES[app][0]
            selected.add(producer)
            pending.append(producer)
    apps = [app for app in APPS if app in selected]
    results = run_suite(configurations, args.output.resolve(), apps, args.timeout, workers)
    Console(soft_wrap=True).print(result_summary(results), end="\n\n")
    from report import generate_report
    generate_report([args.output.resolve()], args.output.resolve() / "report.docx")
    return int(any(
        not config["artifacts_unchanged"] or any(slot["verdict"] != "PASS" for slot in config["slots"])
        for config in results["configurations"]
    ))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError) as exception:
        print(f"e2e: {exception}", file=sys.stderr)
        sys.exit(2)
