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
import time
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from lineage import parse_entities, summarize, validate_capture
from settings import SETTINGS
from workloads import APPS, PREREQUISITES, create_fixtures


HERE = Path(__file__).resolve().parent
BUNDLE_NAME = re.compile(r"spark-(\d+\.\d+)-spline-agent-bundle_(\d+\.\d+)-([A-Za-z0-9._-]+)\.jar")
RESULTS_FILENAME = "results.json"
RESERVED_IDS = frozenset({RESULTS_FILENAME, "fixtures", "fixtures.json", "report.docx", "report.json", "report.csv"})
RUNTIME_PROBE_CLASS = "za.co.absa.spline.e2e.RuntimeProbe"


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
    options = shlex.join(["-XX:ActiveProcessorCount=2", f"-Djava.io.tmpdir={work / 'tmp'}"])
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
    directory.mkdir(parents=True, exist_ok=True)
    environment = isolated_environment(config, work)
    if (directory / "command.json").exists():
        raise ValueError(f"Attempt already exists: {directory}")
    save(directory / "command.json", {"argv": command, "cwd": str(work), "environment": environment, "timeout_seconds": timeout})
    started = datetime.now(timezone.utc).isoformat()
    before = time.monotonic()
    process: subprocess.Popen | None = None
    timed_out = False
    error: str | None = None
    try:
        with (directory / "stdout.log").open("wb") as out, (directory / "stderr.log").open("wb") as err:
            process = subprocess.Popen(command, cwd=work, env=environment, stdout=out, stderr=err, start_new_session=True)  # nosec B603
            save(directory / "process.json", {"pid": process.pid, "process_group": process.pid})
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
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
    result = {
        "started": started, "finished": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(time.monotonic() - before, 3), "timed_out": timed_out,
        "exit_code": process.returncode if process is not None else None, "launch_error": error,
    }
    save(directory / "process-result.json", result)
    return result


def spark_command(config: Configuration, work: Path) -> list[str]:
    options = ["-XX:ActiveProcessorCount=2", f"-Djava.io.tmpdir={work / 'tmp'}"]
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


def probe_runtime(config: Configuration, directory: Path, work: Path, timeout: int) -> dict[str, str]:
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
        print(f"[{config.id}] preflight {name}", flush=True)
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
        or values["JAVA_SPEC"] != java_spec or values["PROCESSORS"] != "2"
    ):
        raise ValueError("Probed runtime does not match requested Spark/Scala/Java/processor cap")
    return values


def preflight(config: Configuration, root: Path, timeout: int) -> dict:
    directory = root / "preflight"
    work = directory / "work"
    work.mkdir(parents=True)
    validate_preflight_artifacts(config)
    values = probe_runtime(config, directory, work, timeout)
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


def run_suite(configurations: list[Configuration], output: Path, apps: list[str], timeout: int) -> dict:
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
    for config, record in zip(configurations, results["configurations"]):
        root = output / config.id
        artifacts = {str(path): sha256(path) for path in config.artifacts() if path.is_file()}
        manifest = {
            "configuration": {**config.__dict__, "spark_home": str(config.spark_home), "java_home": str(config.java_home),
                              "bundle": str(config.bundle), "examples": str(config.examples)},
            "artifacts": artifacts, "apps": apps,
        }
        record["identity"] = hashlib.sha256(json.dumps(
            {"configuration": manifest["configuration"], "artifacts": artifacts}, sort_keys=True,
        ).encode()).hexdigest()
        record["artifacts"] = artifacts
        save(root / "manifest.json", manifest)
        try:
            record["runtime"] = preflight(config, root, timeout)
        except (ValueError, OSError, subprocess.SubprocessError, zipfile.BadZipFile) as error:
            record["preflight_failure"] = str(error)
        for index, app in enumerate(apps):
            print(f"[{config.id}] {app}: starting", flush=True)
            if "preflight_failure" in record:
                result = {"app": app, "verdict": "BLOCKED", "reason": record["preflight_failure"]}
            else:
                try:
                    result = run_app(config, app, root, fixtures, timeout)
                except (ValueError, OSError, KeyError, TypeError) as error:
                    result = {"app": app, "verdict": "FAIL", "application_status": "FAIL", "reason": str(error)}
            save(root / "runs" / app / "result.json", result)
            record["slots"][index] = result
            save(output / RESULTS_FILENAME, results)
            print(f"[{config.id}] {app}: {result['verdict']}", flush=True)
        record["artifacts_unchanged"] = all(Path(path).is_file() and sha256(Path(path)) == digest for path, digest in artifacts.items())
        save(output / RESULTS_FILENAME, results)
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Real Spark bundle smoke testing; see README.md and AGENTS.md.")
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run", help="Run configured distributions serially into a fresh evidence directory")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--id", action="append", dest="ids")
    run.add_argument("--app", action="append", choices=APPS)
    run.add_argument("--timeout", type=int, default=SETTINGS.job_timeout, help="Watchdog seconds per process")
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
    selected = set(args.app or APPS)
    pending = list(selected)
    while pending:
        app = pending.pop()
        if app in PREREQUISITES and PREREQUISITES[app][0] not in selected:
            producer = PREREQUISITES[app][0]
            selected.add(producer)
            pending.append(producer)
    apps = [app for app in APPS if app in selected]
    results = run_suite(configurations, args.output.resolve(), apps, args.timeout)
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
