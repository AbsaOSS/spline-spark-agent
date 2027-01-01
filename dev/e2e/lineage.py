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
            summaries.append(_summarize_plan(plan, matched, anomalies))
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


def validate_capture(metrics: dict, log: str) -> tuple[list[str], list[str]]:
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
    if not metrics["plans"]:
        failures.append("No captured execution plans")
    if not metrics["plans"] == metrics["events"] == metrics["matched_events"]:
        failures.append("Unexpected plan/event accounting")
    if "Template evaluation failed" in log:
        warnings.append("Example label template skipped; tags/appName/user enrichment may be absent (JavaScript engine unavailable).")
    return sorted(set(failures)), warnings


def _summarize_plan(plan: dict, matched: list[dict], anomalies: list[str]) -> dict:
    operations = plan["operations"]
    reads = operations.get("reads", [])
    other = operations.get("other", [])
    write = operations["write"]
    all_operations = reads + other + [write]
    _validate_operations(reads, write, all_operations, anomalies)
    if not any(event.get("planId") == plan.get("id") for event in matched):
        anomalies.append("Plan lacks a successful correlated event")
    return {
        "id": plan.get("id"), "reads": reads, "write": write,
        "operation_names": [operation.get("name", "") for operation in all_operations],
        "counts": {
            "reads": len(reads), "other": len(other), "writes": 1,
            "attributes": len(plan.get("attributes", [])),
            "expressions": sum(len(value) for value in plan.get("expressions", {}).values()),
        },
    }


def _validate_operations(reads: list[dict], write: dict, operations: list[dict], anomalies: list[str]) -> None:
    operation_ids = [operation["id"] for operation in operations]
    if not write.get("outputSource"):
        anomalies.append("Missing write destination")
    if any(not value for value in operation_ids) or len(set(operation_ids)) != len(operation_ids):
        anomalies.append("Missing or duplicate operation IDs")
    if any(child not in operation_ids for operation in operations for child in operation.get("childIds", [])):
        anomalies.append("Dangling immediate operation reference")
    if not all(names_its_sources(read) for read in reads):
        anomalies.append("Empty or malformed read source")


def read_sources(read: dict) -> list[str]:
    """List the source URIs that a read names, leaving out missing and malformed entries."""
    sources = read.get("inputSources")
    if not isinstance(sources, list):
        return []
    return [source for source in sources if source and isinstance(source, str)]


def names_its_sources(read: dict) -> bool:
    """Tell whether a read names its sources as the producer API requires: a non-empty list of non-empty strings."""
    sources = read_sources(read)
    return bool(sources) and sources == read.get("inputSources")
