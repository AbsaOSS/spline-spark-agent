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

<!-- markdownlint-disable-file MD043 -->

# Real-Spark bundle smoke tests

This harness submits the supplied compiled examples to real local Apache Spark
distributions with a supplied Spline bundle on `--jars`. It needs no Spline
server or mock and does not rebuild or repair the JARs under test. This is the
automated recipe for
[#950](https://github.com/AbsaOSS/spline-spark-agent/issues/950).

Use the Make targets below to prepare a reusable tool cache and conduct a
filtered or full smoke-test matrix. Only ready-to-use Hadoop-bundled
distributions are included; exhaustive distribution and connector coverage is
not the goal.
The runner automates submission, isolation, structural lineage checks,
plan/event correlation, accounting and Word reporting. It does not validate
application output values or app-specific lineage semantics.
For AI-assisted review of retained evidence, see [AGENTS.md](AGENTS.md).

## Automated preparation and matrix execution

From the repository root, with already-built JARs in `dist/`:

Supply `spark-<Spark major.minor>-spline-agent-bundle_<Scala binary>-<agent
version>.jar` and the matching `examples_<Scala binary>-<agent version>.jar`.
Preparation fails if a selected bundle's examples are missing; it does not
build or download these JARs.

```bash
make e2e:init
make e2e:all
make e2e SPARK=3.2-3.5 SCALA=2.12,2.13
```

Bare `make e2e` prints usage without preparing tools or running tests. Supply
`SPARK`, `SCALA`, or both to run a filtered matrix. The filtered target prepares
missing prerequisites automatically, so separate initialization is optional.
`e2e:init` prepares tools and distributions and generates the configuration
without running Spark tests. `e2e:all` ignores version selectors and tests all
supplied bundles with matching Hadoop-bundled official binaries. No target
rebuilds the supplied JARs. The supported combinations refer to supplied bundles
with matching official Hadoop-bundled binaries, not every combination in the
project's agent compatibility matrix.

Both `SPARK` and `SCALA` accept major.minor versions, comma-separated lists, and
inclusive ranges. Numeric ordering is used (2.10 follows 2.9). Quote values
containing spaces. When filtering, an omitted selector means all available
versions for that selector; lists can also contain ranges. Only real supported
combinations are selected:

```bash
make e2e:init SPARK=3.5 SCALA=2.13
make e2e SPARK='3.2, 3.4-3.5' SCALA=2.12-2.13
```

### Harness settings

Edit [`config.toml`](config.toml) to configure SDKMAN JDK identifiers, fully
qualified Spark job classes, producer/consumer prerequisites, the number of
parallel Spark provisioning workers, the limit on configurations tested
concurrently, and Spark/JDK provisioning and job timeouts. Python 3.11+ reads
it with the standard-library TOML parser. The
harness reads this explicit file regardless of the working directory, without
loading other configuration files or expanding environment variables.
Missing or invalid harness settings fail before JDK/Spark provisioning.

The `[apps]` table determines execution order. Keep producers before their
consumers, and update `[prerequisites]` when changing the job list. Prerequisite
paths are relative to the producer's `data/output` directory. Selecting a
consumer with `--app` also selects its required producers. JDK identifiers must
match the supported Java 8/11/17 majors; the Spark-to-Java compatibility policy
remains in code.

All `[timeouts]` values must be positive integers in seconds. The runner's
`--timeout` option overrides the configured `job` timeout. The initial Python/uv
environment setup remains independent of these Spark/JDK settings.

`[provisioning].max_parallelism` must be a positive integer and is the upper
limit on Spark runtimes downloaded, extracted and verified at once (set to 1
for sequential Spark provisioning). The actual number is
one per CPU the process may use, never more than the limit. JDK setup remains
sequential. In an interactive terminal, `make e2e:init` shows a
per-distribution progress bar through
download, extraction and validation; byte progress is shown when the server
reports the archive size. Before Spark provisioning, each SDKMAN JDK shows an
activity spinner and elapsed time until installation/reuse and validation
finish, without estimating a download percentage. Progress rendering is
disabled when standard error is redirected; plain preparation messages remain
available.
The same progress displays apply when a matrix target prepares missing runtimes.
An overlapping initialization using the same cache fails rather than sharing it.
If provisioning fails, no new runnable configuration is published and no Spark
jobs start; already verified cache entries remain reusable.
On later runs each cached Spark runtime is shown as `verifying` while
every extracted file is hashed against the cache manifest; its archive is not
read. Only a missing or modified runtime falls back to the archive, which is
hashed against its recorded checksum (`verifying archive`), downloaded again if
that fails, and then extracted.

`[execution].max_parallelism` must be a positive integer and is the upper limit
on how many configurations are tested at once. The actual
number is sized to the host on every run and printed as
`Test parallelism level` before the jobs start, below the detected host
capacity: one configuration per two CPUs
the process may use (its CPU affinity, reduced by a container CPU quota) and
per 2 GiB of memory (available memory on Linux, half the physical memory
elsewhere, reduced to what a container memory limit leaves unused, its file
cache counting as unused), never more than the limit and
never fewer than one. Each running job has a one-processor JVM cap and a 1 GiB
driver heap, yet keeps about two cores busy (JIT and GC threads work beside the
single task thread), which is where those figures come from.
Set the limit to 1 for a
fully serial run. Jobs of one configuration always run one after another. The
runner's `--workers` option sets the number directly, bypassing host sizing.
In an interactive terminal, a matrix run
shows one bar per running configuration with its current job and, below them,
a bold `TOTAL` bar counting finished jobs across all
configurations; failed or blocked jobs and a verdict summary per finished
configuration are printed above the bars. When standard error is redirected,
the per-job `starting`/verdict lines are printed instead and may interleave
across configurations. Results and reports keep the configured order either way.
Every run ends with a `Result:` summary counting passed and failed
configurations and the test verdicts within them, an overall `Verdict:` line
and the report path.

The default cache is `~/Library/Caches/spline-spark-agent/e2e` on macOS, and
`${XDG_CACHE_HOME:-~/.cache}/spline-spark-agent/e2e` on Linux (a relative
`XDG_CACHE_HOME` is ignored). It is reused between runs. The OS or user may
clear cache directories. Choose a different cache location if desired:

```bash
make e2e:init E2E_CACHE="$HOME/Downloads/spline-spark-agent/e2e"
make e2e SPARK=3.5 SCALA=2.13 E2E_CACHE="$HOME/Downloads/spline-spark-agent/e2e"
```

Use the same cache for initialization and subsequent runs. Preparation downloads
verified Hadoop-bundled Spark archives and installs supported full JDKs through
an existing [SDKMAN](https://sdkman.io/install/) installation. SDKMAN is a
development environment prerequisite, including in CI; bootstrap does not
install it. Set `SDKMAN_DIR` if it is installed outside `~/.sdkman`. Runnable
configurations are generated inside the cache. Python requirements are installed
into a cache-local venv; an installed Python 3.11-3.13 is preferred. Otherwise,
uv provisions Python 3.13; if uv is missing it is downloaded with checksum
verification. A host `python3` (3.9+) and internet access are needed for
bootstrap; `E2E_PYTHON` can override the interpreter used by Make. No
system-wide installation is needed. Maven is not required by the harness.
Existing temporary caches are not moved automatically; set `E2E_CACHE` to the
old location to continue using one.

### Download origins and local trust

Spark index/archive requests allow only `archive.apache.org`,
`downloads.apache.org`, and `dlcdn.apache.org`. The uv bootstrap allows
`api.github.com`, `github.com`, `release-assets.githubusercontent.com`,
`objects.githubusercontent.com`, and `github-releases.githubusercontent.com`.
These requests require HTTPS on the default port or port 443, reject userinfo,
and validate every redirect before following it. This policy does not govern
downloads performed by SDKMAN, pip, or uv itself.

The harness is a trusted local developer tool. Executable paths, caches,
configuration files, and output locations must be controlled by trusted local
callers. Cache/output options intentionally select local filesystem paths;
do not expose the CLI as a service accepting untrusted arguments.

There is no Spark/JVM dependency resolution or separate Hadoop-client
provisioning. Spark supplies its own runtime libraries; workloads use only
built-in formats and SQL operations. Existing Maven caches are left untouched
but no longer used.

Each matrix invocation creates a fresh
`dist/e2e-test-results/matrix-<unique-id>/` directory and prints its location.
Completed runs contain the Word report, JSON/CSV summaries, raw logs, captured
lineage and job outputs; interrupted runs may have only partial evidence.
The cache retains a frozen discovery inventory per checkout/input-JAR identity
and generates a new configuration after JARs are rebuilt, while reusing
downloaded tools. Use a new cache directory to intentionally refresh Spark
patches for unchanged inputs.
Final cross-version lineage interpretation remains a review step, not a claim
that operation counts alone prove semantic correctness.

## Matrix discovery and execution

Bootstrap reads the official current/archived Apache indexes and selects the
latest stable patch in each minor line present in the supplied bundle filenames.
It enumerates matching Hadoop-bundled binary packaging variants, not
Hadoop-free, source/PySpark/SparkR archives or unsupported Scala pairs. A
combination with no ready-to-use binary is skipped; explicitly selecting it
fails if no supported combination remains. For example, Spark 2.4 / Scala 2.12
is excluded.
Old frozen inventories are also filtered without deleting them.
The frozen inventory, download provenance,
and generated runnable configurations remain in the cache.

The test policy is Java 8 for Spark 2.x, Java 11 for Spark 3.0-3.2 and Java 17
for Spark 3.3-3.5. Bootstrap installs the native JDKs pinned in `config.toml`,
only as needed by the selected distributions. The default Java 8 identifier
matches the project's `.sdkmanrc`.
Missing JDK versions are installed sequentially in isolated SDKMAN workspaces.
Installed JDKs are reused from SDKMAN's normal candidates directory, not
`E2E_CACHE`, and are checked by the harness alone, without running SDKMAN or
contacting its server. The user's SDKMAN configuration, default Java and shared
temporary files are not changed.
Overlapping harness installs of the same version fail fast; do not run manual
`sdk install` or `sdk uninstall` for those versions during preparation.
SDKMAN owns download/checksum verification; the harness enables its checksum
checks and verifies full-JDK executables and the Java major. Unlike Spark,
SDKMAN-managed JDK trees are not hashed/repaired by the harness. Runtime
preflight still verifies the actual Java runtime and records
vendor/build/architecture.
Bootstrap records SDKMAN identifiers and Java homes in the cache manifest.
Existing cached Azul JDKs and historical provenance are left untouched.
No nonexistent combinations
or externally assembled Hadoop runtimes are added.

Matrix execution (`make e2e:all` or filtered `make e2e`) runs the configured
apps for its selected distributions (all nine supplied examples by default).
`Example2Job` runs before `Example4RDDJob`, whose input must come from the same
configuration in that invocation. A producer with a nonzero process exit or
timeout blocks its dependent app. A lineage-only failure still fails the
producer's slot, but does not by itself block its consumer if the producer
process succeeded.
Independent apps/configurations continue after failures. A watchdog stops any
process that exceeds the configured `job` timeout. Ctrl-C terminates every
running owned process group; unfinished slots stay recorded as not executed.
There is no destructive reset, in-place retry or result overwrite.

The underlying runner exits with `0` when selected slots passed core checks
and artifact hashes are unchanged (warnings may remain); `1` means
failed/blocked slots or changed artifacts; `2` means an
invocation/configuration/reporting error. Interrupted runs retain their last
saved accounting, including not-executed slots.

Before apps, the harness compiles/submits a tiny runtime probe and runs stock
SparkPi without Spline. It verifies Spark patch, Scala binary, requested Java
major and the one-processor JVM cap; exact Java vendor/build/architecture and
Hadoop/Scala versions go into the report. An environment failure blocks the
selected slots and is not misreported as an agent defect.

### Apple silicon limitation

Spark 2.2 and 2.3 cannot be tested on macOS ARM64 (Apple silicon). Their
distributions bundle `snappy-java-1.1.2.6`, which has no native library for
that platform, so every job that writes Parquet with the default Snappy
compression fails with `SnappyError: [FAILED_TO_LOAD_NATIVE_LIBRARY]`. Spark
2.4 and later bundle a Snappy that supports the platform. This is a limitation
of the Spark runtime, not a Spline bundle defect, and the harness does not
change the codec or add a replacement JAR to work around it
([#963](https://github.com/AbsaOSS/spline-spark-agent/issues/963)).

On such a host, bootstrap leaves the Spark 2.2 and 2.3 distributions out of
the matrix and reports each one as skipped on standard error. They are not
downloaded and get no slots in the results. A selection that contains only
those versions fails. The exclusion applies to macOS ARM64 alone; to cover
Spark 2.2 and 2.3, run the matrix on another platform, such as Linux x86_64.

## Workloads and checks

The descriptions below identify the supplied examples; they are not asserted by
the harness.

| App | Description |
|---|---|
| Example1SuccessJob | Two CSV sources: filter, join, project, append Parquet |
| Example2Job | Cache, union, two persisted Parquet stages |
| Example4RDDJob | Same-configuration Parquet/RDD/DataFrame boundary |
| CodelessInitExampleJob | Application-configured listener and CSV/Parquet |
| JavaExampleJob | Java API initialization, CSV overwrite |
| UnionJob | In-memory unions/filters and Parquet |
| JansBeerJob | Two CSV sources: join, per-capita expressions, append Parquet |
| OtherJob | Same-configuration Parquet projection |
| MareksJob | Same-configuration Parquet/CSV join, filter and sort |

File inputs are small made-up fixtures generated per invocation; in-memory
examples use their own built-in data. Application result contents are not read
or validated; these examples exercise Spline lineage.
`Example4RDDJob` consumes the same-configuration `Example2Job` output;
`OtherJob` and `MareksJob` consume `JansBeerJob` output. Selecting a consumer
also selects its producer.
All nine workloads are existing classes in the supplied examples JAR; the
harness compiles no application classes.
XML and Excel connector examples are not included.

Lineage uses `spark.spline.lineageDispatcher=console` and
`spark.spline.lineageDispatcher.console.stream=OUT`. The parser extracts API 1.2
plan/event JSON from mixed console text, retains offsets and separate entity
files, and validates nonempty captures, plan/operation IDs and references,
required read/write fields and successful plan/event correlation. It does not
check example-specific sources, destinations, formats, modes or operations, or
require captured paths to exist. Spline initialization failure is checked even
when Spark exits zero. Nonzero process exits and timeouts fail the slot.

Operations, attribute/expression counts and raw/compact JSON sizes are retained
for rough comparison. Read-node counts are not distinct-source counts; repeated
union/cache branches can refer to the same source. RDD and in-memory jobs need
not expose an ordinary datasource read. Different Spark optimizers need not emit
byte-identical graphs.

## Isolation and dependency policy

Configurations run concurrently,
up to `[execution].max_parallelism` at a time; jobs
within a configuration run serially. Each job has an allowlisted environment,
isolated HOME, Spark/Hadoop configuration, JVM temp/warehouse/local directories
and working directory, loopback driver networking on ephemeral ports, no UI and
a 1 GiB driver heap, so concurrent jobs share only read-only runtimes, JARs and
fixtures. Apps hard-code `local[*]`, so
the processor cap is applied to both launcher and driver JVMs;
`--master local[1]` alone would not cap them. `TMPDIR` alone does not isolate
Java temp files.

Java 17 driver options include
`--add-opens=java.base/sun.net.www.protocol.jar=ALL-UNNAMED`, needed by the
tested bundle/reflection setup. This option is not passed to Java 8.

The example's JavaScript-based label template may be skipped on Java 17.
This yields a warning: `tags`, `appName`, and `user` enrichment may be absent.
It is a structural-lineage pass, **not** a semantic or complete
metadata-feature pass.
The runner does not disable default lineage filters to avoid the warning.

Only the supplied Spline bundle is added via `--jars`. Do not add another
Spline module, connector, Spark, Scala or Hadoop implementation to mask a
bundle failure. Nonempty legacy `connectors` or `hadoop_classpath` configuration
entries are rejected; regenerate the configuration with `e2e:init`.

No user Spark/Hadoop configuration files, cloud credentials, external data or
production services are needed. Do not put secrets in harness configuration or
submit args: allowlisted settings and command arrays are deliberately saved
as evidence.

## Evidence and reports

A completed matrix run creates the following files. Interrupted runs retain
partial accounting/evidence and may not have reports or every per-configuration
directory.

```text
results.json                 selected slots and persistent outcomes
fixtures/                    synthetic input files
fixtures.json                fixture hashes
<configuration>/manifest.json artifact paths/hashes and selected apps
<configuration>/preflight/    runtime probe, stock job, version evidence
<configuration>/runs/<app>/  command/env, logs, status and lineage
report.docx                  summary tables and per-bundle/app detail
report.json, report.csv      machine-readable summary and comparison metrics
```

Hashes cover supplied bundle/examples JARs and are rechecked at the
end. Runtime archive checksums and provenance are retained by bootstrap in the
user cache. Generated test evidence is ignored by Git.

New runs do not generate `output-validation.json` or output-value verdicts.
Historical evidence and its recorded verdicts remain unchanged.

After initialization, locate the cache's Python environment from the repository
root. This works on both macOS and Linux and respects `E2E_CACHE`:

```bash
CACHE_PYTHON="$(python3 -c '
import sys
sys.path.insert(0, "dev/e2e")
from cache_paths import cache_path
print(cache_path() / "venv/bin/python")
')"
```

Combine previous runs without resubmitting Spark, substituting your actual
evidence directories:

```bash
"$CACHE_PYTHON" dev/e2e/run.py report \
  --input dist/e2e-test-results/matrix-first \
  --input dist/e2e-test-results/matrix-second \
  --output dist/e2e-test-results/combined.docx
```

Inputs are ordered oldest to newest; the last occurrence of a configuration/app
supplies its current verdict, with prior attempts retained in the JSON report.
Use stable IDs only for the same configuration. A blocked/new failure must not
be hidden by choosing an older passing result. Choose a fresh report filename
inside `dist/e2e-test-results/`.

Word generation checks OOXML integrity and reopens the document. No visual
rendering is claimed. For investigation of existing results, follow the
evidence-analysis guidance in [AGENTS.md](AGENTS.md).

### Select individual apps or override the watchdog

After initialization, use `CACHE_PYTHON` from above and the configuration path
printed by `make e2e:init`. The runner also accepts repeatable `--id` and
`--app` selectors:

```bash
"$CACHE_PYTHON" dev/e2e/run.py run \
  --config /path/to/generated-config.json \
  --output dist/e2e-test-results/selected-apps \
  --app Example4RDDJob \
  --timeout 300
```

Replace the configuration path and choose a fresh output directory. This command
launches Spark jobs; selecting `Example4RDDJob` also runs its required producer
`Example2Job`. `--timeout` applies to each process, including runtime preflight.

## Test the harness without Spark

```bash
make e2e:self-test
```

The self-test entry point accepts no additional arguments; test discovery stays
confined to the repository's harness tests.

This prepares only the cache-local Python environment and test dependencies if
needed. It does not require `e2e:init`, built JARs or a JDK, and does not
download Spark distributions or submit jobs. It respects `E2E_CACHE` and fails
the Make target if any test fails.

These are focused provisioning/settings/runner/parser/report regression tests,
not substitutes for actual Spark submissions. The full matrix is intentionally
not an automatic unit-test/CI dependency because it requires multiple large
distributions and different JDKs. Another Python 3.11-3.13 environment on macOS
or Linux with `requirements.txt` installed can also run these tests without
provisioning Spark.
