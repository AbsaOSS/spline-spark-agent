<!--
Copyright 2026 ABSA Group Limited

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Real-Spark bundle smoke tests

This harness submits the compiled examples to real local Apache Spark distributions
with a supplied Spline bundle on `--jars`. It needs no Spline server and does not
rebuild or repair the JARs under test. It was extracted from the Spark 3.5 / Scala
2.13 pilot for [#950](https://github.com/AbsaOSS/spline-spark-agent/issues/950).

Use the [AI recipe](AI_RECIPE.md) to prepare runtimes/connectors and conduct a
pilot or the full supported matrix. The runner automates submission, isolation,
output assertions, lineage extraction, accounting and Word reporting. Runtime
downloads, connector resolution and final anomaly interpretation are deliberately
separate preparation/review steps, not hidden changes to the test classpath.

## Prerequisites

- macOS or Linux, Python 3.11-3.13, and the dependencies below.
- Already-built bundle and examples JARs, usually in `dist/` (`make build:all`).
- Official Spark binary distributions and full JDKs for the selected combinations.
  Use the release-specific Apache support documentation. The test policy is Java
  8 for Spark 2.x, Java 11 for Spark 3.0-3.2 and Java 17 for Spark 3.3-3.5.
  Use a recent Java 8 update supporting `-XX:ActiveProcessorCount`.
- Matching XML/Excel connectors and only their necessary additional dependencies
  for the three affected apps. Missing connectors block those apps, not the others.
- Hadoop-free Spark binaries also require a compatible, separately provisioned
  Hadoop client classpath. They cannot run without Hadoop client libraries.

From the repository root:

```bash
python3.11 -m venv dev/e2e/.venv
dev/e2e/.venv/bin/python -m pip install -r dev/e2e/requirements.txt
cp dev/e2e/config.example.json dev/e2e/config.local.json
```

Edit `config.local.json` to match your local paths. Paths are relative to the
configuration file, unless absolute or prefixed with `~`. There are no embedded
user/session paths in the tool. A JDK home must contain `bin/java`, `bin/javac`
and `bin/jar`; on macOS this is often the extracted archive's `Contents/Home`.
The checked-in configuration is an **example**, not automatic provisioning.

## Discover the matrix

```bash
dev/e2e/.venv/bin/python dev/e2e/discover.py --dist dist \
  > dev/e2e/matrix.local.json
```

This reads the official current/archived Apache indexes and selects the latest
stable patch in each minor line present in your bundle filenames. It enumerates
every matching binary packaging variant, not source/PySpark/SparkR archives or
unsupported Scala pairs. It only retrieves directory listings, not binaries.
Review and freeze the output before provisioning. Verify the actual Scala
version after extraction; the runner's runtime probe checks it again.

The discovery output contains download/checksum URLs and bundle/examples
matches. It is an inventory, **not** a runnable configuration: add verified local
Spark/JDK/connector/Hadoop paths to `config.local.json`.

Add one `configurations` entry per downloaded Spark/Scala/Hadoop packaging
combination. IDs must be unique and describe the actual binary. Do not construct
nonexistent combinations: for example Spark 2.4.8 / Scala 2.12 is available only
as a Hadoop-free binary, whereas Spark 3.5 / Scala 2.13 has a Hadoop3 binary.
The inventory is driven by actual supplied bundles; it does not invent bundles
for additional Scala versions supported upstream.

## Run a pilot or a campaign

Run all nine apps for one selected configuration:

```bash
dev/e2e/.venv/bin/python dev/e2e/run.py run \
  --config dev/e2e/config.local.json \
  --id spark-3.5.10-scala-2.13-hadoop3 \
  --output dev/e2e/results/pilot-001
```

Run only the connector-free join example first:

```bash
dev/e2e/.venv/bin/python dev/e2e/run.py run \
  --config dev/e2e/config.local.json \
  --id spark-3.5.10-scala-2.13-hadoop3 \
  --app Example1SuccessJob \
  --output dev/e2e/results/join-001
```

Omit `--id` and `--app` to run every configured distribution and all nine apps.
Both selectors can be repeated. Selecting `Example4RDDJob` automatically includes
`Example2Job` first; the RDD app only receives output from that configuration in
that invocation. A failed producer blocks its dependent app.

Every invocation requires a **new output directory**. There is no destructive
reset, in-place retry or result overwrite. Independent apps/configurations
continue after failures. The default watchdog is 240 seconds per process;
`--timeout` changes it. Ctrl-C terminates the current owned process group.

Exit codes: `0` means all selected slots passed core checks and artifact hashes
are unchanged (warnings may remain); `1` means failed/blocked slots or changed
artifacts; `2` means an invocation/configuration/reporting error. Interrupted runs
retain their last saved accounting, including not-executed slots.

Before apps, the harness compiles/submits a tiny runtime probe and runs stock
SparkPi without Spline. It verifies Spark patch, Scala binary, requested Java
major and the two-processor JVM cap; exact Java vendor/build/architecture and
Hadoop/Scala versions go into the report. An environment failure blocks the
selected slots and is not misreported as an agent defect.

### Workloads and checks

| App | Coverage | Writes |
|---|---|---:|
| Example1SuccessJob | Two CSV sources, filters, join, projection, append Parquet | 1 |
| Example2Job | Cache, union, two persisted Parquet stages | 2 |
| Example4RDDJob | Same-configuration Parquet/RDD/DataFrame boundary | 1 |
| CodelessInitExampleJob | Application-configured listener and CSV/Parquet | 1 |
| JavaExampleJob | Java API initialization, CSV overwrite | 1 |
| UnionJob | In-memory unions/filters and Parquet | 1 |
| Example3Job | XML/nested data, explode/aggregate/union | 1 |
| ExcelJob | Excel read/expression/write | 1 |
| WindowFunctionJob | Window expressions and Excel output | 1 |

All inputs are small made-up fixtures generated per invocation. Parquet/CSV and
Excel outputs are read and checked, including join nulls, union duplicates,
filter results and RDD doubled values. XML checks ignore nondeterministic
generated grouping IDs but preserve expected titles/authors.

Lineage uses `spark.spline.lineageDispatcher=console` and
`spark.spline.lineageDispatcher.console.stream=OUT`. The parser extracts API 1.2
plan/event JSON from mixed console text, retains offsets and separate entity
files, and validates nonempty payloads, operation IDs/references, successful
event correlation, expected write counts/modes/paths and local read URIs.
Spline initialization failure is checked even when Spark exits zero.

Operations, attribute/expression counts and raw/compact JSON sizes are retained
for rough comparison. Read-node counts are not distinct-source counts; repeated
union/cache branches can refer to the same source. RDD and in-memory jobs need
not expose an ordinary datasource read. Different Spark optimizers need not emit
byte-identical graphs.

### Isolation and dependency policy

The harness runs serially with an allowlisted environment, isolated HOME,
Spark/Hadoop configuration, JVM temp/warehouse/local directories, loopback
driver networking, no UI and a 1 GiB driver heap. Apps hard-code `local[*]`, so
the processor cap is applied to both launcher and driver JVMs; `--master local[2]`
alone would not cap them. `TMPDIR` alone does not isolate Java temp files.

Java 17 driver options include
`--add-opens=java.base/sun.net.www.protocol.jar=ALL-UNNAMED`, needed by the tested
bundle/reflection setup. This option is not passed to Java 8.

The example's JavaScript-based label template may be skipped on Java 17.
This yields a warning: `tags`, `appName`, and `user` enrichment may be absent.
It is a core-lineage/output pass, **not** a complete metadata-feature pass.
The runner does not disable default lineage filters to avoid the warning.

Specify only connector JARs and necessary transitive dependencies in
`connectors.xml`/`connectors.excel`; other apps receive no connectors. Do not add
another Spline module, Spark, Scala or Hadoop implementation to mask a bundle
failure. The runner rejects common conflicting library filenames, but this is
not a substitute for reviewing resolved dependency contents. The Excel 0.20.4
artifact is already an assembly; do not resolve its POM indiscriminately.

`hadoop_classpath` is an explicit array of JAR paths (or Java classpath wildcard
entries such as `/path/to/hadoop/share/hadoop/common/*`), joined into
`SPARK_DIST_CLASSPATH`. Use it **only** for Hadoop-free Spark, with the exact
compatible Hadoop version documented in provenance. Do not mix other Spark or
Scala JARs into that client classpath.

No user configuration files, cloud credentials, external data or production
services are needed. Do not put secrets in local configuration or submit args:
allowlisted settings and command arrays are deliberately saved as evidence.

## Evidence and reports

Each result root contains:

```text
results.json                 selected slots and persistent outcomes
fixtures/                    synthetic input files
fixtures.json                fixture hashes
<configuration>/manifest.json artifact paths/hashes and selected apps
<configuration>/preflight/    runtime probe, stock job, version evidence
<configuration>/runs/<app>/  command/env, logs, status, lineage, output checks
report.docx                  summary tables and per-bundle/app detail
report.json, report.csv      machine-readable summary and comparison metrics
```

Hashes cover supplied bundle/examples/connector JARs and are rechecked at the
end. Runtime archive checksum/provenance collection is part of preparation in
the AI recipe. Generated artifacts, local configs and the venv are ignored by
Git. Keep downloaded runtimes in `~/Downloads` or another reusable local cache.

Combine previous runs without resubmitting Spark:

```bash
dev/e2e/.venv/bin/python dev/e2e/run.py report \
  --input dev/e2e/results/pilot-001 \
  --input dev/e2e/results/retry-002 \
  --output dev/e2e/results/combined.docx
```

Inputs are ordered oldest to newest; the last occurrence of a configuration/app
supplies its current verdict, with prior attempts retained in the JSON report.
Use stable IDs only for the same configuration. A blocked/new failure must not
be hidden by choosing an older passing result. Choose a fresh report filename.

Word generation checks OOXML integrity and reopens the document. No visual
rendering is claimed. For the full campaign, use the AI recipe to reconcile
discovery inventory versus attempted/blocked slots, inspect size/count/source
anomalies and add explanations. String checks are a smoke test, not proof that
all possible secrets or semantic defects are absent.

## Test the harness without Spark

```bash
dev/e2e/.venv/bin/python -m unittest discover -s dev/e2e/tests -v
```

These are focused runner/parser/output/report regression tests, not substitutes
for actual Spark submissions. The full matrix is intentionally not an automatic
unit-test/CI dependency because it requires multiple large distributions and
different JDKs.
