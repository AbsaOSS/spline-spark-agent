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
import re
import shlex
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import NamedTuple

from lineage import names_its_sources, read_sources
from terminal import path_link

NORMAL_STYLE = "Normal"
TITLE_STYLE = "Title"
HEADING_1_STYLE = "Heading 1"
HEADING_2_STYLE = "Heading 2"
HEADING_3_STYLE = "Heading 3"
HEADING_4_STYLE = "Heading 4"
OVERVIEW_TEXT_STYLE = "Overview Text"
OVERVIEW_HEADING_STYLE = "Overview Heading"
INLINE_CODE_STYLE = "Inline Code"
CODE_BLOCK_STYLE = "Code Block"
TABLE_STYLE = "Light Shading Accent 1"

BODY_FONT = "Arial"
CODE_FONT = "Courier New"

BODY_TEXT_COLOR = "263445"
TITLE_TEXT_COLOR = "142C47"
HEADING_1_TEXT_COLOR = "173B60"
HEADING_2_TEXT_COLOR = "245578"
HEADING_3_TEXT_COLOR = "2D5268"
HEADING_4_TEXT_COLOR = "466378"
INLINE_CODE_TEXT_COLOR = "174E72"
CODE_BLOCK_TEXT_COLOR = "EDF2F7"
CODE_OPTION_TEXT_COLOR = "8ED0F9"

CODE_BLOCK_FILL_COLOR = "202C3A"
TABLE_HEADER_FILL_COLOR = "DBE7F1"
TABLE_ALTERNATE_ROW_FILL_COLOR = "F3F7FA"
TABLE_ROW_FILL_COLOR = "FFFFFF"
SUCCESS_FILL_COLOR = "D9EEDC"
WARNING_FILL_COLOR = "FFF0C2"
FAIL_FILL_COLOR = "F8DADA"
BLOCKED_FILL_COLOR = "E3E8ED"


def configure_document(document: object) -> None:
    from docx.enum.section import WD_ORIENT
    from docx.enum.style import WD_STYLE_TYPE
    from docx.oxml.ns import qn
    from docx.shared import Inches, Pt, RGBColor

    def set_font(style: object, name: str) -> None:
        style.font.name = name
        fonts = style.element.rPr.rFonts
        for attribute in ("asciiTheme", "hAnsiTheme", "eastAsiaTheme", "cstheme"):
            fonts.attrib.pop(qn(f"w:{attribute}"), None)

    section = document.sections[0]
    section.orientation = WD_ORIENT.PORTRAIT
    section.page_width, section.page_height = Inches(8.3), Inches(11.7)
    section.left_margin = section.right_margin = Inches(0.7)
    section.top_margin = section.bottom_margin = Inches(0.65)

    styles = document.styles
    normal = styles[NORMAL_STYLE]
    set_font(normal, BODY_FONT)
    normal.font.size = Pt(10)
    normal.font.color.rgb = RGBColor.from_string(BODY_TEXT_COLOR)
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.line_spacing = 1.12

    for name, size, color, before, after in (
        (TITLE_STYLE, 25, TITLE_TEXT_COLOR, 0, 12),
        (HEADING_1_STYLE, 18, HEADING_1_TEXT_COLOR, 18, 8),
        (HEADING_2_STYLE, 14, HEADING_2_TEXT_COLOR, 14, 6),
        (HEADING_3_STYLE, 11.5, HEADING_3_TEXT_COLOR, 10, 4),
        (HEADING_4_STYLE, 10, HEADING_4_TEXT_COLOR, 8, 3),
    ):
        style = styles[name]
        set_font(style, BODY_FONT)
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = RGBColor.from_string(color)
        style.paragraph_format.space_before = Pt(before)
        style.paragraph_format.space_after = Pt(after)
        style.paragraph_format.keep_with_next = True

    styles[HEADING_1_STYLE].paragraph_format.page_break_before = True

    overview = styles.add_style(OVERVIEW_TEXT_STYLE, WD_STYLE_TYPE.PARAGRAPH)
    overview.base_style = normal
    overview.font.size = Pt(9.5)
    overview.paragraph_format.space_after = Pt(4)
    overview.paragraph_format.line_spacing = 1.05

    overview_heading = styles.add_style(OVERVIEW_HEADING_STYLE, WD_STYLE_TYPE.PARAGRAPH)
    overview_heading.base_style = styles[HEADING_1_STYLE]
    overview_heading.font.size = Pt(14)
    overview_heading.paragraph_format.page_break_before = False
    overview_heading.paragraph_format.space_before = Pt(10)
    overview_heading.paragraph_format.space_after = Pt(4)

    inline = styles.add_style(INLINE_CODE_STYLE, WD_STYLE_TYPE.CHARACTER)
    set_font(inline, CODE_FONT)
    inline.font.size = Pt(9)
    inline.font.color.rgb = RGBColor.from_string(INLINE_CODE_TEXT_COLOR)

    block = styles.add_style(CODE_BLOCK_STYLE, WD_STYLE_TYPE.PARAGRAPH)
    block.base_style = normal
    set_font(block, CODE_FONT)
    block.font.size = Pt(9)
    block.font.color.rgb = RGBColor.from_string(CODE_BLOCK_TEXT_COLOR)
    block.paragraph_format.left_indent = Inches(0.16)
    block.paragraph_format.right_indent = Inches(0.16)
    block.paragraph_format.space_before = Pt(5)
    block.paragraph_format.space_after = Pt(9)
    block.paragraph_format.line_spacing = 1.1


def add_inline_code(document: object, label: str, value: str) -> None:
    paragraph = document.add_paragraph()
    paragraph.add_run(label).bold = True
    paragraph.add_run(value, style=INLINE_CODE_STYLE)


def format_command(argv: list[str]) -> str:
    """Format recorded arguments as escaped POSIX text for display, not execution."""
    groups: list[list[str]] = []
    for argument in argv:
        if not groups or argument.startswith("--"):
            groups.append([argument])
        else:
            groups[-1].append(argument)
    return " \\\n  ".join(shlex.join(group) for group in groups)


def add_code_block(document: object, text: str) -> None:
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    from docx.shared import RGBColor

    paragraph = document.add_paragraph(style=CODE_BLOCK_STYLE)
    shading = OxmlElement("w:shd")
    shading.set(qn("w:fill"), CODE_BLOCK_FILL_COLOR)
    paragraph._p.get_or_add_pPr().append(shading)
    position = 0
    for match in re.finditer(r"(?<!\S)--[a-zA-Z][a-zA-Z0-9-]*", text):
        paragraph.add_run(text[position:match.start()])
        option = paragraph.add_run(match.group())
        option.font.color.rgb = RGBColor.from_string(CODE_OPTION_TEXT_COLOR)
        position = match.end()
    paragraph.add_run(text[position:])


class Build(NamedTuple):
    """The agent bundle and the Spark build that a configuration pairs."""

    bundle: str | None
    spark_version: str | None
    scala_binary: str | None


class KnownConfigurations:
    """What every configuration ID has stood for in the results read so far."""

    def __init__(self) -> None:
        """Start with no configuration seen."""
        self._builds: dict[str, Build] = {}
        self._identities: dict[str, str] = {}

    def require_same_artifacts(self, config: dict) -> None:
        """Reject a configuration ID that earlier results used for different artifacts."""
        config_id = config["id"]
        build = Build(config.get("bundle"), config.get("spark_version"), config.get("scala_binary"))
        identity = config.get("identity")  # missing from a configuration that an interrupted run never started
        same_build = self._builds.setdefault(config_id, build) == build
        same_identity = not identity or self._identities.setdefault(config_id, identity) == identity
        if not (same_build and same_identity):
            raise ValueError(f"Configuration ID reused for different artifacts: {config_id}")


def collect_results(roots: list[Path]) -> dict:
    """Merge results, oldest first, into every configuration's latest record and every app slot's attempts."""
    configurations: dict[str, dict] = {}
    known = KnownConfigurations()
    attempts: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for root in roots:
        content = json.loads((root / "results.json").read_text(encoding="utf-8"))
        for config in content["configurations"]:
            known.require_same_artifacts(config)
            configurations[config["id"]] = {key: value for key, value in config.items() if key != "slots"}
            for slot in config["slots"]:
                attempts[(config["id"], slot["app"])].append({**slot, "results_root": str(root)})
    slots = []
    for (config_id, app), history in attempts.items():
        slots.append({"configuration": config_id, "app": app, "latest": history[-1], "attempts": history})
    return {"configurations": list(configurations.values()), "slots": slots}


def recorded_metrics(result: dict) -> dict:
    """Return the metrics that a slot result records, or none when they are missing or malformed."""
    metrics = result.get("metrics")
    return metrics if isinstance(metrics, dict) else {}


def comparison_rows(slots: list[dict]) -> list[list[str]]:
    rows = []
    for slot in slots:
        latest = slot["latest"]
        metrics = recorded_metrics(latest)
        counts = metrics.get("operations", {})
        rows.append([
            slot["configuration"], slot["app"], latest["verdict"], str(len(slot["attempts"])),
            str(metrics.get("plans", 0)), str(metrics.get("events", 0)),
            str(counts.get("reads", 0)), str(counts.get("other", 0)), str(counts.get("writes", 0)),
            str(metrics.get("compact_json_bytes", 0)), str(len(latest.get("warnings", []))),
        ])
    return rows


def table_row_fill(row_index: int) -> str:
    if row_index == 0:
        return TABLE_HEADER_FILL_COLOR
    if row_index % 2 == 0:
        return TABLE_ALTERNATE_ROW_FILL_COLOR
    return TABLE_ROW_FILL_COLOR


def table_status_fill(value: str, status: str, fill: str) -> str:
    value = value.strip()
    if status == "verdict":
        return {
            "PASS": SUCCESS_FILL_COLOR, "PASSED": SUCCESS_FILL_COLOR,
            "WARN": WARNING_FILL_COLOR, "WARNING": WARNING_FILL_COLOR, "WARNINGS": WARNING_FILL_COLOR,
            "FAIL": FAIL_FILL_COLOR, "FAILED": FAIL_FILL_COLOR, "BLOCKED": BLOCKED_FILL_COLOR,
        }.get(value.upper(), fill)
    if value.isdigit() and int(value) > 0:
        return {
            "passed": SUCCESS_FILL_COLOR, "warnings": WARNING_FILL_COLOR,
            "failed": FAIL_FILL_COLOR, "blocked": BLOCKED_FILL_COLOR,
        }[status]
    return fill


def format_table_cell(cell: object, fill: str, header: bool, code: bool) -> None:
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    from docx.shared import Pt

    shading = OxmlElement("w:shd")
    shading.set(qn("w:fill"), fill)
    cell._tc.get_or_add_tcPr().append(shading)
    for paragraph in cell.paragraphs:
        paragraph.paragraph_format.space_after = Pt(2)
        paragraph.paragraph_format.line_spacing = 1.0
        for run in paragraph.runs:
            run.font.size = Pt(9)
            if header:
                run.bold = True
            elif code:
                run.font.name = CODE_FONT
                run.font.size = Pt(8)


def add_table(
    document: object, headers: list[str], rows: list[list[str]], code_columns: tuple[int, ...],
    widths: tuple[float, ...], status_columns: dict[int, str],
) -> None:
    from docx.oxml import OxmlElement
    from docx.shared import Inches

    table = document.add_table(rows=1, cols=len(headers))
    table.style = TABLE_STYLE
    table.autofit = False
    for column, width in zip(table.columns, widths):
        column.width = Inches(width)
    for cell, value in zip(table.rows[0].cells, headers):
        cell.text = value
    header_properties = table.rows[0]._tr.get_or_add_trPr()
    header_properties.append(OxmlElement("w:tblHeader"))
    for values in rows:
        for cell, value in zip(table.add_row().cells, values):
            cell.text = str(value)
    for row_index, row in enumerate(table.rows):
        for column_index, cell in enumerate(row.cells):
            cell.width = Inches(widths[column_index])
            fill = table_row_fill(row_index)
            if row_index > 0 and column_index in status_columns:
                fill = table_status_fill(cell.text, status_columns[column_index], fill)
            format_table_cell(cell, fill, row_index == 0, column_index in code_columns)


def write_summary_files(summary: dict, destination: Path) -> None:
    if destination.suffix.lower() != ".docx":
        raise ValueError("Report output must be a .docx file; its .json and .csv summaries are written alongside")
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() or destination.with_suffix(".json").exists() or destination.with_suffix(".csv").exists():
        raise ValueError("Report output already exists; choose a fresh filename")
    destination.with_suffix(".json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    headers = ["Configuration", "App", "Verdict", "Attempts", "Plans", "Events", "Reads", "Other", "Writes", "JSON bytes", "Warnings"]
    with destination.with_suffix(".csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(headers)
        writer.writerows(comparison_rows(summary["slots"]))


def bundle_summary_rows(bundles: dict[str, list[dict]], slots: list[dict]) -> list[list[str]]:
    rows = []
    for bundle, configurations in bundles.items():
        ids = {config["id"] for config in configurations}
        selected = [slot for slot in slots if slot["configuration"] in ids]
        verdicts = Counter(slot["latest"]["verdict"] for slot in selected)
        rows.append([
            Path(bundle).name, str(len(ids)), str(verdicts["PASS"]),
            str(sum(bool(slot["latest"].get("warnings")) for slot in selected)),
            str(verdicts["FAIL"]), str(verdicts["BLOCKED"]),
        ])
    return rows


def add_overview(document: object, summary: dict, bundles: dict[str, list[dict]]) -> None:
    document.add_heading("Spline agent real-Spark smoke tests", 0)
    counts = Counter(slot["latest"]["verdict"] for slot in summary["slots"])
    document.add_paragraph(
        f"{len(summary['configurations'])} configuration(s), {len(summary['slots'])} selected application slots: "
        + ", ".join(f"{key}={value}" for key, value in sorted(counts.items()))
        + ". Current PASS criteria cover successful execution and structural lineage with correlated events, "
        "not application results or lineage semantics; historical attempts retain their recorded verdicts. "
        "Inspect warnings for incomplete metadata features.",
        style=OVERVIEW_TEXT_STYLE,
    )
    document.add_paragraph(
        "Only listed configurations and apps are accounted for. Blocked/not-executed slots and untested combinations are not passes. "
        "The latest supplied attempt determines each result.",
        style=OVERVIEW_TEXT_STYLE,
    )
    document.add_paragraph("Bundle summary", style=OVERVIEW_HEADING_STYLE)
    document.add_paragraph("Warnings count affected slots and may overlap with other outcomes.", style=OVERVIEW_TEXT_STYLE)
    add_table(
        document, ["Bundle", "Configs", "Passed", "Warnings", "Failed", "Blocked"],
        bundle_summary_rows(bundles, summary["slots"]), (0,),
        (2.65, 0.75, 0.8, 1.0, 0.8, 0.9), {2: "passed", 3: "warnings", 4: "failed", 5: "blocked"},
    )
    document.add_paragraph("Distribution summary", style=OVERVIEW_HEADING_STYLE)
    add_table(document, ["Configuration", "Spark / Scala / Hadoop", "Java vendor / full runtime / architecture"], [
        [
            config["id"],
            " / ".join(config.get("runtime", {}).get(key, "unverified") for key in ("SPARK", "SCALA", "HADOOP")),
            " / ".join(config.get("runtime", {}).get(key, "unverified") for key in ("JAVA_VENDOR", "JAVA_RUNTIME", "ARCH")),
        ] for config in summary["configurations"]
    ], (0,), (2.3, 1.7, 2.9), {})


def add_plan_summary(document: object, plan: dict) -> None:
    write = plan["write"]
    reads = plan["reads"]
    sources = sorted({source for read in reads for source in read_sources(read)})
    unnamed = sum(not names_its_sources(read) for read in reads)
    extra = write.get("extra")
    destination_type = extra.get("destinationType") if isinstance(extra, dict) else None
    document.add_paragraph(
        f"Reads: {len(reads)} operations, {len(sources)} distinct source URI(s). "
        f"Append: {write.get('append')}; "
        f"type={destination_type}."
    )
    add_inline_code(document, "Write: ", str(write.get("outputSource")))
    for source in sources:
        add_inline_code(document, "Source: ", source)
    if unnamed:
        document.add_paragraph(f"Not listed: missing or malformed sources of {unnamed} read operation(s).")


def add_slot_section(document: object, slot: dict) -> None:
    latest = slot["latest"]
    app_heading = document.add_heading(f"{slot['app']}: {latest['verdict']}", 3)
    app_heading.paragraph_format.page_break_before = True
    for message in [latest.get("reason", ""), *latest.get("failures", []), *latest.get("warnings", [])]:
        if message:
            document.add_paragraph(message)
    add_inline_code(document, "Evidence: ", latest.get("evidence", latest["results_root"]))
    for plan in recorded_metrics(latest).get("plan_summaries", []):
        add_plan_summary(document, plan)
    command_file = Path(latest["evidence"]) / "command.json" if latest.get("evidence") else None
    if command_file and command_file.exists():
        command = json.loads(command_file.read_text(encoding="utf-8"))
        document.add_paragraph("Command", style=HEADING_4_STYLE)
        add_code_block(document, format_command(command["argv"]))


def add_configuration_section(document: object, config: dict, slots: list[dict]) -> None:
    document.add_heading(config["id"], 2)
    document.add_paragraph(f"Artifact hashes unchanged after run: {config.get('artifacts_unchanged', False)}")
    if config.get("preflight_failure"):
        document.add_paragraph("Runtime preflight: " + config["preflight_failure"])
    selected = [slot for slot in slots if slot["configuration"] == config["id"]]
    rows = [
        [row[1], row[2], row[10], row[3], f"{row[4]} / {row[5]}", f"{row[6]} / {row[7]} / {row[8]}", row[9]]
        for row in comparison_rows(selected)
    ]
    add_table(
        document, ["App", "Status", "Warnings", "Attempts", "Plans /\nevents", "Reads / other /\nwrites", "JSON\nbytes"],
        rows, (0,), (1.7, 0.7, 0.75, 0.7, 0.8, 1.2, 1.05), {1: "verdict", 2: "warnings"},
    )
    for slot in selected:
        add_slot_section(document, slot)


def add_comparison_section(document: object, slots: list[dict]) -> None:
    document.add_heading("Cross-configuration comparison", 1)
    document.add_paragraph(
        "The CSV lists per-app operation counts and compact JSON sizes for rough comparison. "
        "Different Spark optimizers, duplicated read nodes, cache/RDD boundaries and generated IDs can differ legitimately. "
        "Raw graph equality is not asserted. Unexpected differences still require the evidence review described in dev/e2e/AGENTS.md."
    )
    for app in sorted({slot["app"] for slot in slots}):
        samples = [slot for slot in slots if slot["app"] == app and slot["latest"]["verdict"] == "PASS"]
        recorded = [recorded_metrics(slot["latest"]).get("compact_json_bytes") for slot in samples]
        sizes = [size for size in recorded if isinstance(size, int)]
        if len(sizes) > 1:
            document.add_paragraph(f"{app}: {len(sizes)} passing configurations; compact JSON size range {min(sizes)}-{max(sizes)} bytes.")


def add_evidence_section(document: object, roots: list[Path], configurations: list[dict]) -> None:
    document.add_heading("Limitations and evidence", 1)
    document.add_paragraph(
        "Supplied examples with synthetic local fixtures only; no external-service or intentional-failure examples. "
        "Structural checks do not validate application output values or app-specific lineage semantics. "
        "Generated workspaces use an allowlisted environment. "
        "OOXML and document content are checked programmatically; no visual rendering is claimed."
    )
    for root in roots:
        add_inline_code(document, "Results: ", str(root / "results.json"))
    artifacts = sorted({
        (path, digest)
        for config in configurations for path, digest in config.get("artifacts", {}).items()
    })
    if artifacts:
        document.add_heading("Appendix: artifact fingerprints", 1)
        document.add_paragraph(
            "SHA-256 fingerprints identify the exact JARs tested, even when filenames are reused. "
            "The harness also compares fingerprints before and after each run to detect changed artifacts. "
            "They support reproducibility; they do not prove that the JARs or captured lineage are correct."
        )
        for path, digest in artifacts:
            add_inline_code(document, "Artifact: ", path)
            add_inline_code(document, "SHA-256: ", digest)


def validate_report(destination: Path, slots: list[dict]) -> None:
    from docx import Document

    with zipfile.ZipFile(destination) as archive:
        if archive.testzip() is not None:
            raise ValueError("Invalid Word archive")
    reopened = Document(destination)
    headings = {paragraph.text for paragraph in reopened.paragraphs}
    for slot in slots:
        if f"{slot['app']}: {slot['latest']['verdict']}" not in headings:
            raise ValueError("Missing report slot")


def generate_report(roots: list[Path], destination: Path) -> None:
    from docx import Document

    summary = collect_results(roots)
    write_summary_files(summary, destination)
    document = Document()
    configure_document(document)
    bundles: dict[str, list[dict]] = defaultdict(list)
    for config in summary["configurations"]:
        bundles[config["bundle"]].append(config)
    add_overview(document, summary, bundles)
    for bundle, configurations in bundles.items():
        document.add_heading(Path(bundle).name, 1)
        for config in configurations:
            add_configuration_section(document, config, summary["slots"])
    add_comparison_section(document, summary["slots"])
    add_evidence_section(document, roots, summary["configurations"])
    document.save(destination)
    validate_report(destination, summary["slots"])
    print(f"Full report: {path_link(destination)}", flush=True)
