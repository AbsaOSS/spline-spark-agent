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
import re
from pathlib import Path
from urllib.parse import unquote, urlparse


HEADER = re.compile(r"^(ExecutionPlan|ExecutionEvent) \(apiVersion: ([^)]+)\):\s*$", re.MULTILINE)


def parse_entities(text: str) -> tuple[list[dict], list[str]]:
    entities: list[dict] = []
    errors: list[str] = []
    headers = list(HEADER.finditer(text))
    for index, header in enumerate(headers):
        limit = headers[index + 1].start() if index + 1 < len(headers) else len(text)
        start = header.end()
        start += len(text[start:limit]) - len(text[start:limit].lstrip())
        try:
            payload, length = json.JSONDecoder().raw_decode(text[start:limit])
            if header[2] != "1.2":
                raise ValueError(f"Unsupported producer API: {header[2]}")
            if not isinstance(payload, dict) or not payload:
                raise ValueError("Empty or non-object lineage entity")
            entities.append({
                "kind": header[1], "payload": payload, "header_offset": header.start(),
                "payload_offset": start, "payload_end": start + length,
                "raw_bytes": len(text[start:start + length].encode("utf-8")),
            })
        except ValueError as error:
            errors.append(f"{header[1]} at offset {header.start()}: {error}")
    return entities, errors


def summarize(entities: list[dict], errors: list[str]) -> dict:
    plans = [entity["payload"] for entity in entities if entity["kind"] == "ExecutionPlan"]
    events = [entity["payload"] for entity in entities if entity["kind"] == "ExecutionEvent"]
    anomalies = list(errors)
    ids = [plan.get("id") for plan in plans]
    if any(not isinstance(value, str) or not value for value in ids) or len(set(map(str, ids))) != len(ids):
        anomalies.append("Missing or duplicate plan IDs")
    valid_ids = {value for value in ids if isinstance(value, str) and value}
    matched = [
        event for event in events
        if isinstance(event.get("planId"), str) and event["planId"] in valid_ids and not event.get("error")
    ]
    if len(matched) != len(events):
        anomalies.append("Unmatched or unsuccessful execution event")
    summaries: list[dict] = []
    for plan in plans:
        try:
            operations = plan["operations"]
            reads = operations.get("reads", [])
            other = operations.get("other", [])
            write = operations["write"]
            all_operations = reads + other + [write]
            operation_ids = [operation["id"] for operation in all_operations]
            if not write.get("outputSource"):
                anomalies.append("Missing write destination")
            if any(not value for value in operation_ids) or len(set(operation_ids)) != len(operation_ids):
                anomalies.append("Missing or duplicate operation IDs")
            if any(child not in operation_ids for operation in all_operations for child in operation.get("childIds", [])):
                anomalies.append("Dangling immediate operation reference")
            if any(not read.get("inputSources") or not all(read["inputSources"]) for read in reads):
                anomalies.append("Empty read source")
            if not any(event.get("planId") == plan.get("id") for event in matched):
                anomalies.append("Plan lacks a successful correlated event")
            summaries.append({
                "id": plan.get("id"), "reads": reads, "write": write,
                "operation_names": [operation.get("name", "") for operation in all_operations],
                "counts": {
                    "reads": len(reads), "other": len(other), "writes": 1,
                    "attributes": len(plan.get("attributes", [])),
                    "expressions": sum(len(value) for value in plan.get("expressions", {}).values()),
                },
            })
        except (KeyError, TypeError, AttributeError) as error:
            anomalies.append(f"Malformed execution plan: {type(error).__name__}")
    return {
        "plans": len(plans), "events": len(events), "matched_events": len(matched),
        "raw_json_bytes": sum(entity["raw_bytes"] for entity in entities),
        "compact_json_bytes": sum(len(json.dumps(entity["payload"], separators=(",", ":")).encode()) for entity in entities),
        "operations": {
            key: sum(plan["counts"][key] for plan in summaries)
            for key in ("reads", "other", "writes", "attributes", "expressions")
        },
        "plan_summaries": summaries, "anomalies": anomalies,
    }


def local_path(uri: str, workspace: Path) -> Path:
    parsed = urlparse(uri)
    path = Path(unquote(parsed.path)).resolve()
    if parsed.scheme != "file" or parsed.netloc not in ("", "localhost") or not path.is_relative_to(workspace.resolve()):
        raise ValueError("Source or destination URI outside isolated workspace")
    if not path.exists():
        raise ValueError("Source or destination path does not exist")
    return path


def validate_capture(
    entities: list[dict], metrics: dict, log: str, workspace: Path, outputs: list[Path], app: str, spark_version: str,
) -> tuple[list[str], list[str]]:
    failures = list(metrics["anomalies"])
    warnings: list[str] = []
    if "Spline successfully initialized. Spark Lineage tracking is ENABLED." not in log:
        failures.append("No successful Spline initialization marker")
    if re.search(
        r"initialization failed|tracking is DISABLED|NoClassDefFoundError|ClassNotFoundException|"
        r"NoSuchMethodError|AbstractMethodError|Exception in thread|ERROR .*Spline|ERROR .*QueryExecution",
        log, re.IGNORECASE,
    ):
        failures.append("Initialization, linkage, or listener failure in logs")
    if any(metrics[key] != len(outputs) for key in ("plans", "events", "matched_events")):
        failures.append("Unexpected plan/event/write accounting")
    destinations: list[Path] = []
    reads = []
    names = []
    for plan in metrics["plan_summaries"]:
        reads.extend(plan["reads"])
        names.extend(plan["operation_names"])
        try:
            destinations.append(local_path(plan["write"]["outputSource"], workspace))
            expected_append = app in ("Example1SuccessJob", "Example4RDDJob")
            if plan["write"].get("append") is not expected_append:
                failures.append("Unexpected append/overwrite mode")
            expected_format = "excel" if app in ("ExcelJob", "WindowFunctionJob") else "csv" if app == "JavaExampleJob" else "parquet"
            if expected_format not in (plan["write"].get("extra", {}).get("destinationType") or "").lower():
                failures.append("Unexpected write format")
            for read in plan["reads"]:
                for source in read["inputSources"]:
                    local_path(source, workspace)
        except (ValueError, KeyError, TypeError) as error:
            failures.append(str(error))
    if sorted(map(str, destinations)) != sorted(str(path.resolve()) for path in outputs):
        failures.append("Write destinations do not match all expected outputs")
    expected_sources = {
        "Example1SuccessJob": (("csv", "wikidata.csv"), ("csv", "domain.csv")),
        "Example2Job": (("csv", "wikidata.csv"), ("parquet", "job2_stage1_results")),
        "CodelessInitExampleJob": (("csv", "wikidata.csv"),),
        "JavaExampleJob": (("csv", "wikidata.csv"),),
        "Example3Job": (("xml", "nasa.xml"),),
        "ExcelJob": (("excel", "test.xlsx"),),
    }
    for source_type, filename in expected_sources.get(app, ()):
        if not any(
            source_type in (read.get("extra", {}).get("sourceType") or "").lower()
            and any(source.endswith("/" + filename) for source in read.get("inputSources", []))
            for read in reads
        ):
            failures.append(f"Missing expected {source_type} source: {filename}")
    expected_names = {
        "Example1SuccessJob": ("Join", "Project"), "Example2Job": ("Union", "Filter"),
        "Example3Job": ("Generate", "Aggregate", "Union"), "UnionJob": ("Union",),
        "WindowFunctionJob": ("Window",),
    }
    for name in expected_names.get(app, ()):
        if name not in names:
            failures.append(f"Missing expected operation: {name}")
    if app == "Example4RDDJob" and not any("RDD" in (name or "") for name in names):
        failures.append("Missing expected RDD boundary")
    for entity in entities:
        payload = entity["payload"]
        if entity["kind"] == "ExecutionPlan" and payload.get("systemInfo", {}).get("version") != spark_version:
            failures.append("Captured Spark version differs from runtime")
        failures.extend(scan_values(payload, entity["kind"]))
    if "Template evaluation failed" in log:
        warnings.append("Example label template skipped; tags/appName/user enrichment may be absent (JavaScript engine unavailable).")
    return sorted(set(failures)), warnings


def scan_values(value: object, location: str) -> list[str]:
    findings: list[str] = []
    if isinstance(value, dict):
        for key, child in value.items():
            findings.extend(scan_values(child, f"{location}.{key}"))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            findings.extend(scan_values(child, f"{location}[{index}]"))
    elif isinstance(value, str):
        if "\ufffd" in value or any(ord(char) < 32 and char not in "\n\r\t" for char in value):
            findings.append(f"Garbled string at {location}")
        if len(value) > 10000:
            findings.append(f"Unexpectedly large string at {location}")
        if re.search(r"NoClassDefFoundError|NoSuchMethodError|Traceback \(most recent call last\)", value):
            findings.append(f"Exception-like metadata at {location}")
    return findings
