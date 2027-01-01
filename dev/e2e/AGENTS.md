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

# E2E result analysis

Use [README.md](README.md) for harness commands, setup and result formats.
These notes apply when analyzing existing runs; they do not authorize a new
Spark campaign.

## Evidence

Runs are stored under the repository's `dist/e2e-test-results/`. Accounting is
saved in `results.json` before execution; completed runs also include
`report.docx`, `report.json`, `report.csv`, synthetic fixtures and
per-configuration evidence. Interrupted runs may have incomplete evidence and
no reports. Inspect the result summary first, then consult the relevant
manifest, recorded command, logs and parsed lineage for any app or
configuration that needs investigation. The user cache contains runtime
provenance. Older runs may also contain output-validation evidence; preserve it
without treating it as a current requirement. Initialization alone creates
configuration/provenance in the user cache, not a Spark test result.

## Investigation

- Reconcile the requested scope with the frozen inventory and recorded slots.
  Classify each expected slot as executed, failed, blocked or not attempted;
  absence is never a pass.
- A run on a macOS ARM64 host leaves out Spark 2.2 and 2.3 by design
  ([README](README.md#apple-silicon-limitation)). Classify their inventory
  rows as not attempted and report the coverage gap; they are neither passes
  nor failures.
- Treat coverage as the supplied bundle/ready-to-use Hadoop-bundled distribution
  inventory, not every supported agent Spark/Scala pair. SDKMAN JDK preparation
  is sequential, Spark provisioning is concurrent, configurations are tested
  concurrently, and Spark jobs within a configuration are serial.
- Compare the same app across distribution variants, Scala versions and Spark
  releases. Use counts, sizes and read/write details as triage signals, not as
  proof of equivalence or defects.
- Validate lineage structure, required fields, references and successful
  plan/event correlation. Current automated checks do not validate application
  result values or example-specific lineage semantics. Account for legitimate
  optimizer, cache, RDD and generated-ID differences.
- Check producer-before-consumer execution in the same configuration. Nonzero
  producer exits/timeouts block consumers; a lineage-only producer failure does
  not by itself block a consumer when the producer process succeeded.
- Classify failures from evidence as provisioning/runtime, connector/app,
  bundle/classloading or lineage. Separate observed facts from hypotheses;
  record unresolved uncertainty instead of guessing.
- Treat automated PASS as a structural smoke check, not complete semantic
  validation or proof that sensitive values are absent. JavaScript-based
  example labels can be skipped when the runtime has no JavaScript engine.

## Boundaries and findings

- Preserve original results and supplied JARs. Do not edit evidence, alter
  dependencies, or rerun Spark jobs merely to investigate captured results.
  Ask before starting additional jobs or a larger campaign.
- For requested harness changes, `make e2e:self-test` checks synthetic
  provisioning/runner/parser/report behavior without real JDK/Spark provisioning
  or Spark jobs; it may prepare Python and test dependencies. Passing self-tests
  do not establish real-distribution or full-matrix coverage.
- Inspect only generated synthetic fixtures and captured outputs. Never read
  credentials, secrets, unrelated user data or external production data. Do not
  quote unexpected potentially sensitive values in findings.
- Report each finding with the observation, expected behavior, evidence path,
  likely cause, confidence and remaining uncertainty. Clearly state coverage
  and limitations; do not present a pilot as full-matrix validation.
