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

import csv
import json
from pathlib import Path


APPS = (
    "Example1SuccessJob", "Example2Job", "Example4RDDJob", "CodelessInitExampleJob",
    "JavaExampleJob", "UnionJob", "Example3Job", "ExcelJob", "WindowFunctionJob",
)
OUTPUTS = {
    "Example1SuccessJob": ("job1_results",),
    "Example2Job": ("job2_stage1_results", "job2_stage2_results"),
    "Example4RDDJob": ("jobrdd_results",),
    "CodelessInitExampleJob": ("codeless_init_job_results",),
    "JavaExampleJob": ("java-sample.csv",),
    "UnionJob": ("union_job_results",),
    "Example3Job": ("job3_results",),
    "ExcelJob": ("result.xlsx",),
    "WindowFunctionJob": ("window_function_job_result",),
}
CSV_ROWS = (
    ("Aster", "aa", 20, 20000), ("Birch", "aa", 5, 15000), ("Cedar", "bb", 30, 12000),
    ("Delta", "zz", 50, 2000), ("Elm", "aa", 2, 500), ("Fir", "bb", 8, 5000), ("Grove", "cc", 40, 900),
)


def connector_for(app: str) -> str | None:
    if app == "Example3Job":
        return "xml"
    if app in ("ExcelJob", "WindowFunctionJob"):
        return "excel"
    return None


def create_fixtures(destination: Path) -> None:
    from openpyxl import Workbook

    destination.mkdir(parents=True, exist_ok=True)
    with (destination / "wikidata.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("page_title", "domain_code", "count_views", "total_response_size"))
        writer.writerows(CSV_ROWS)
    (destination / "domain.csv").write_text("d_code,d_name\naa,Alpha\nbb,Beta\n", encoding="utf-8")
    (destination / "nasa.xml").write_text(
        '<datasets><dataset subject="astronomy"><reference><source>'
        '<journal><title>Orbit Notes</title><author><initial>A</initial><lastName>Dummy</lastName></author></journal>'
        '<other><title>Star Atlas</title><author><initial>B</initial><lastName>Sample</lastName></author>'
        '<author><initial>C</initial><lastName>Example</lastName></author></other>'
        '</source></reference></dataset><dataset subject="botany"><reference><source>'
        '<journal><title>Leaf Notes</title><author><initial>D</initial><lastName>Fiction</lastName></author></journal>'
        '</source></reference></dataset></datasets>', encoding="utf-8",
    )
    book = Workbook()
    for row in (("number", "text"), (1, "alpha"), (3, "beta")):
        book.active.append(row)
    book.save(destination / "test.xlsx")
    book.close()


def expected_parquet() -> dict[str, list[dict]]:
    columns = ("page_title", "domain_code", "count_views", "total_response_size")
    return {
        "job1_results": [
            {"page": "Aster", "domain": "Alpha", "count_views": 20},
            {"page": "Cedar", "domain": "Beta", "count_views": 30},
            {"page": "Delta", "domain": None, "count_views": 50},
        ],
        "job2_stage1_results": [dict(zip(columns, CSV_ROWS[index])) for index in (0, 1, 0, 2)],
        "job2_stage2_results": [{"name": "Aster", "count": 20}, {"name": "Aster", "count": 20}, {"name": "Birch", "count": 5}],
        "jobrdd_results": [{"foo": 40}, {"foo": 40}, {"foo": 10}],
        "codeless_init_job_results": [
            {"page": CSV_ROWS[index][0], "count_views": CSV_ROWS[index][2]} for index in (0, 2, 3)
        ],
        "union_job_results": [{"_1": a, "_2": b, "_3": c} for a, b, c in ((1, 2, 3), (4, 5, 6), (4, 5, 6))],
    }


def validate_outputs(app: str, work: Path) -> list[dict]:
    import pyarrow.parquet as parquet
    from openpyxl import load_workbook

    checks: list[dict] = []
    for name in OUTPUTS[app]:
        path = work / "data/output/batch" / name
        record = {"path": str(path), "valid": False}
        try:
            if name in expected_parquet():
                rows = parquet.read_table(path).to_pylist()
                actual = sorted(json.dumps(row, sort_keys=True) for row in rows)
                expected = sorted(json.dumps(row, sort_keys=True) for row in expected_parquet()[name])
                record.update(rows=len(rows), valid=actual == expected)
            elif name == "job3_results":
                rows = parquet.read_table(path).to_pylist()
                authors: dict[str, list[str]] = {}
                for row in rows:
                    authors.setdefault(row["title"], []).extend(
                        f"{author['initial']} {author['lastName']}" for author in row["authors"]
                    )
                record.update(rows=len(rows), valid={
                    title: sorted(values) for title, values in authors.items()
                } == {"Orbit Notes": ["A Dummy"], "Star Atlas": ["B Sample", "C Example"]})
            elif name == "java-sample.csv":
                rows: list[list[str]] = []
                for part in sorted(path.glob("part-*")):
                    with part.open(encoding="utf-8", newline="") as stream:
                        rows.extend(csv.reader(stream))
                record.update(rows=len(rows), valid=sorted(rows) == sorted([list(map(str, row)) for row in CSV_ROWS]))
            else:
                with path.open("rb") as stream:
                    book = load_workbook(stream, data_only=True)
                    rows = [
                        list(row) for row in book.active.iter_rows(values_only=True)
                        if any(value is not None for value in row)
                    ]
                    book.close()
                if app == "ExcelJob":
                    valid = len(rows) == 3 and rows[0][2] == "text" and [row[1:3] for row in rows[1:]] == [[2, "alpha"], [4, "beta"]]
                else:
                    maxima = {"Cell phone": 6000, "Tablet": 6500}
                    valid = (
                        len(rows) == 11 and rows[0] == ["product", "category", "revenue", "revenue_difference"]
                        and all(row[3] == maxima[row[1]] - row[2] for row in rows[1:])
                    )
                record.update(rows=len(rows), valid=valid)
        except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
            record["error"] = f"{type(error).__name__}: {error}"
        checks.append(record)
    return checks
