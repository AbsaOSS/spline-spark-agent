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

import copy
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lineage import parse_entities, summarize


def capture_entities(plans: list[dict], events: list[dict]) -> tuple[list[dict], list[str]]:
    text = "\n".join(
        [f"ExecutionPlan (apiVersion: 1.2):\n{json.dumps(plan)}" for plan in plans]
        + [f"ExecutionEvent (apiVersion: 1.2):\n{json.dumps(event)}" for event in events]
    )
    return parse_entities(text)


class LineageSummaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = {
            "id": "dummy-plan",
            "operations": {
                "reads": [{"id": "read", "name": "DummyRead", "inputSources": ["dummy://input"]}],
                "other": [{"id": "other", "name": "DummyTransform", "childIds": ["read"]}],
                "write": {
                    "id": "write", "name": "DummyWrite", "outputSource": "dummy://output",
                    "childIds": ["other"],
                },
            },
            "attributes": [{"id": "dummy-attribute"}],
            "expressions": {"literals": [{}, {}], "functions": [{}]},
        }

    def test_malformed_plans_do_not_hide_later_valid_summaries(self) -> None:
        cases = (
            ({"operations": {}}, ["Malformed execution plan: KeyError"]),
            ({"operations": []}, ["Malformed execution plan: AttributeError"]),
            ({"operations": {"reads": None, "write": {"id": "write"}}}, ["Malformed execution plan: TypeError"]),
            (
                {"operations": {"write": {"id": ["dummy-unhashable"]}}},
                ["Missing write destination", "Malformed execution plan: TypeError"],
            ),
            ({"attributes": None}, ["Malformed execution plan: TypeError"]),
            ({"expressions": None}, ["Malformed execution plan: AttributeError"]),
        )
        for fields, expected_anomalies in cases:
            with self.subTest(fields=fields):
                malformed = {**self.plan, **fields, "id": "malformed-plan"}
                entities, errors = capture_entities(
                    [malformed, self.plan], [{"planId": "malformed-plan"}, {"planId": "dummy-plan"}],
                )
                metrics = summarize(entities, errors)
                self.assertEqual(errors, [])
                self.assertEqual(metrics["anomalies"], expected_anomalies)
                self.assertEqual((metrics["plans"], metrics["events"], metrics["matched_events"]), (2, 2, 2))
                self.assertEqual(len(metrics["plan_summaries"]), 1)
                summary = metrics["plan_summaries"][0]
                self.assertEqual(summary["id"], "dummy-plan")
                self.assertEqual(summary["operation_names"], ["DummyRead", "DummyTransform", "DummyWrite"])
                self.assertEqual(
                    metrics["operations"], {"reads": 1, "other": 1, "writes": 1, "attributes": 1, "expressions": 3},
                )

    def test_operation_anomalies_keep_order_and_do_not_discard_summaries(self) -> None:
        plan = copy.deepcopy(self.plan)
        plan["operations"] = {
            "reads": [{"id": "duplicate", "inputSources": [""]}],
            "other": [{"id": "duplicate"}],
            "write": {"id": "write", "childIds": ["absent"]},
        }
        entities, errors = capture_entities([plan], [{"planId": "dummy-plan"}])
        errors.append("Dummy parser failure")
        metrics = summarize(entities, errors)
        self.assertEqual(errors, ["Dummy parser failure"])
        self.assertEqual(metrics["anomalies"], [
            "Dummy parser failure",
            "Missing write destination",
            "Missing or duplicate operation IDs",
            "Dangling immediate operation reference",
            "Empty or malformed read source",
        ])
        self.assertEqual(len(metrics["plan_summaries"]), 1)

    def test_read_sources_must_be_a_list_of_strings(self) -> None:
        for sources in ("dummy://input", [42], ["dummy://input", 7], {"dummy://input": 1}, 42, None, []):
            with self.subTest(sources=sources):
                plan = copy.deepcopy(self.plan)
                plan["operations"]["reads"][0]["inputSources"] = sources
                entities, errors = capture_entities([plan], [{"planId": "dummy-plan"}])
                metrics = summarize(entities, errors)
                self.assertEqual(metrics["anomalies"], ["Empty or malformed read source"])
                self.assertEqual(len(metrics["plan_summaries"]), 1)

    def test_only_successful_events_satisfy_each_plans_correlation(self) -> None:
        other_plan = {**self.plan, "id": "other-plan"}
        entities, errors = capture_entities([self.plan, other_plan], [
            {"planId": "dummy-plan", "error": {"message": "dummy failure"}},
            {"planId": "unknown-plan"},
            {"planId": []},
            {"planId": "other-plan", "error": None},
        ])
        metrics = summarize(entities, errors)
        self.assertEqual((metrics["plans"], metrics["events"], metrics["matched_events"]), (2, 4, 1))
        self.assertEqual(metrics["anomalies"], [
            "Unmatched or unsuccessful execution event",
            "Plan lacks a successful correlated event",
        ])
        self.assertEqual([plan["id"] for plan in metrics["plan_summaries"]], ["dummy-plan", "other-plan"])


if __name__ == "__main__":
    unittest.main()
