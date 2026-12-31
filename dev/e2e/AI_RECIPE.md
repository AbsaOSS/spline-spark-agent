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

# AI recipe: test supplied Spline bundles end-to-end

Use this as a task recipe, not as permission to run a full matrix when the user
requested only a pilot. Read [README.md](README.md) and the associated GitHub
issue first. Work in the existing repository; never inspect credentials or
unrelated user data. Do not rebuild supplied artifacts or repair bundle
dependencies unless that is a separate explicit task.

## Recipe 1: bounded pilot

Suggested request to an AI coding assistant:

> Use dev/e2e/README.md and dev/e2e/AI_RECIPE.md to run one real-Spark pilot for
> a selected supplied bundle, for example Spark 3.5 / Scala 2.13. Select the
> latest stable Spark patch in that minor line and one matching official binary.
> Prepare a local configuration, run all nine successful batch apps with the
> repository harness, retain immutable evidence and produce the Word report.
> Diagnose failures without changing supplied JARs. Stop after this combination;
> report exact runtime versions, all app verdicts, counts and limitations.

Procedure:

1. Inspect the worktree and `dist` filenames. Match the examples JAR's Scala
   binary and agent version to the bundle. Read the nine app sources and
   dispatcher implementation if changed since this harness was developed.
2. Run `discover.py` and select the requested combination. Freeze the patch,
   download URL, checksum and archive identity. Do not substitute the POM patch
   if the user requested latest patches.
3. Inventory only relevant runtime/cache paths. Download missing official Spark
   binaries/checksums and a vendor JDK for the host OS/architecture into
   `~/Downloads` or the user's chosen reusable cache. Avoid global installs.
   Verify published archive digests **before extraction**, use safe archive
   extraction, and retain URL/digest/vendor/build provenance in the evidence
   directory. Use bounded network timeouts and detect partial downloads.
4. Choose a documented supported JDK. Policy: Java 8 for Spark 2.x, Java 11 for
   Spark 3.0-3.2, Java 17 for Spark 3.3-3.5. Check release-specific docs rather
   than calling any version universally recommended. Prefer native architecture;
   record any agreed fallback explicitly.
5. For a Hadoop-free binary, provide one matching supported Hadoop client via
   `hadoop_classpath`/`SPARK_DIST_CLASSPATH`, following Apache's
   [Hadoop-free instructions](https://spark.apache.org/docs/2.4.8/hadoop-provided.html).
   Resolve the exact client version from release/build metadata, not an arbitrary
   newest Hadoop. Do not add this client to a Hadoop-bundled binary.
6. Resolve only XML/Excel application dependencies from Maven Central, taking
   versions from the project profiles as starting points. Check actual
   Spark/Scala compatibility and duplicate library contents. Do not dump
   `examples/target/libs` onto the classpath or use broad `--packages` during runs.
   For the tested Spark 3.5 / Scala 2.13 setup, XML used
   `com.databricks:spark-xml_2.13:0.14.0` with `org.glassfish.jaxb:txw2:2.3.4`
   and `org.apache.ws.xmlschema:xmlschema-core:2.2.5`; Excel used the assembly
   `com.crealytics:spark-excel_2.13:3.5.1_0.20.4`.
   These are a tested starting point, not a universal version matrix.
7. Prepare an ignored `*.local.json` configuration, with paths to the actual
   extracted JDK home and dependency JARs. Install Python requirements into an
   ignored venv using a supported Python version; run the harness tests.
8. Run `Example1SuccessJob` first if validating a new environment. Then run all
   nine apps to a fresh output directory. The tool records stock preflight,
   versions and results. Report meaningful progress after preflight and each
   app; do not spend a long silent interval polishing report code.
9. Preserve every failed attempt. Read the generated command/log/result/lineage
   evidence and distinguish runtime setup, connector/app behavior, bundle
   classloading and actual lineage defects. Fix harness/fixture mistakes in
   version-controlled code with focused regression tests; rerun affected slots
   into a new directory. Do not silently add Spline/Spark/Scala/Hadoop libraries
   to convert an agent failure into a pass.
10. Inspect the report and workload-specific read/write details. Validate
    expected output data, correlated events, modes/formats, operation counts,
    null essentials, empty payloads and garbled/exception-like strings. Inspect
    only generated synthetic output; never search real credentials or secret
    stores. Do not quote unexpected potentially sensitive values in a report.
11. Combine attempts in chronological order with `run.py report`. Clearly
    qualify skipped JavaScript label enrichment on Java 17. Check source
    artifact hashes, account for every selected slot, retain downloads, and
    ensure no task-owned processes remain. Return report/evidence paths and
    what remains untested. Do not claim cross-version validation from a pilot.

## Recipe 2: all supplied bundles and official binary variants

Suggested request:

> Run the full real-Spark campaign described in dev/e2e. For every supplied
> bundle, use the latest stable PATCH in its Spark MINOR line, every published
> matching Scala/Hadoop binary packaging variant, and the nine selected apps.
> Keep per-run evidence and produce a consolidated Word report with per-bundle
> sections and a coverage reconciliation against the frozen discovery inventory.
> Preserve failed/blocked cases honestly and do not modify the artifacts.

Use the pilot procedure, plus:

- Confirm scope before downloading/running a large campaign. A request to build
  this harness or inspect a plan is not a request to execute every combination.
- Enumerate actual binary archives with `discover.py`. Do not multiply by
  nonexistent variants or add Scala combinations with no supplied bundle.
  Do not test historical patches when latest was requested. Keep discovery
  JSON immutable for that campaign; if releases change, explicitly choose
  whether to start a new campaign.
- Provision one configuration per matching binary and reconcile their IDs with
  the inventory. Hadoop-free binaries get one recorded compatible client, not
  a Cartesian product with every Hadoop release.
- Pilot the oldest Spark/Java line and every Scala binary before launching the
  remainder. Keep execution serial on shared hosts.
- Known boundary: the project documents no codeless initialization on Spark
  2.2. Preserve that application's actual result and explain the documented
  limitation, rather than injecting a global listener to make it pass.
- Run all configured distributions with `run.py run`. Continue independent
  slots after failures; mark missing prerequisites BLOCKED, never PASS. If
  interrupted, use a fresh output directory for remaining/rerun configurations
  and merge reports, without deleting evidence.
- Compare each app across Hadoop variants first, then Scala within a Spark
  minor, then Spark minors. Use CSV counts/sizes and per-plan read/write details.
  Explain optimizer/cache/RDD differences; do not demand identical operation
  names, grouping IDs or byte-for-byte JSON.
- Treat missing writes/reads, empty plans, invalid JSON, unmatched/failed events,
  unexpected destinations/formats and substantial unexplained size/count drops
  as investigation items. A numeric outlier alone is not proof of a defect.
- Reconcile discovered configurations times selected apps against results.
  List executed, failed, blocked and not-attempted totals; no absent combination
  counts as a pass. Include exact Java vendor/build/architecture per
  distribution, original JAR hashes and any diagnostic classpath deviations.
- The generated Word report provides tables and evidence sections. Add a
  separate reviewed interpretation if needed; never imply automated count/size
  summaries are a complete semantic or metadata/security validation.

## Upstream references

- [Current Spark distributions](https://downloads.apache.org/spark/)
- [Spark release archive](https://archive.apache.org/dist/spark/)
- Release-specific documentation:
  `https://archive.apache.org/dist/spark/docs/<version>/`
- The repository's compatibility table, POM profiles, example sources and
  `ConsoleLineageDispatcher` / `AbstractJsonLineageDispatcher`.
