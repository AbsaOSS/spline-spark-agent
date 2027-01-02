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

# Instructions for AI agents

SonarCloud and Codacy analyse every pull request, and one new finding is
enough to fail their checks. CodeRabbit and Copilot review it as well. The
rules below record what those checks and reviews have already rejected in
this repository, so that it is not written again. Follow them in every
change.

When a check or a review reports a kind of finding that is not listed here,
verify it against the current code. If it is valid, fix it and add a rule to
the matching section: say what to write, then name in brackets the tool and
its rule, or the reviewer.

Keep this file consistent as it grows. Revise an existing rule instead of
adding a second one on the same subject, and correct or remove a rule that
the code or the checks no longer bear out.

A directory can have an `AGENTS.md` of its own for its specific tasks, such
as [dev/e2e/AGENTS.md](dev/e2e/AGENTS.md).

## All languages

- Name properties, classes, methods and variables so that the code explains
  itself to a human reader. Add a comment only when it is absolutely
  necessary. (Maintainer review)

## Python

- Give each function one job. When its branches and loops start to nest,
  move a step into a function or a type named after what that step does.
  (SonarCloud `python:S3776`, cognitive complexity)
- Name a string literal that is used repeatedly as a constant.
  (SonarCloud `python:S1192`)
- Never nest one conditional expression in another; give the inner one a
  statement of its own. (SonarCloud `python:S3358`)
- In a regular expression, use the shorthand for a character class that has
  one, such as `\w`. (SonarCloud `python:S6353`)
- Avoid a regular expression whose repetitions can match the same text in
  more than one way, because it backtracks. (SonarCloud `python:S8786`)
- Keep a docstring to one line, and put further explanation in a comment
  beside the code it explains. (Codacy pydocstyle `D213`)
- Give a docstring to every `__init__` and to every other method whose name
  starts and ends with two underscores. (Codacy pydocstyle `D107`, `D105`)
- Submit work to an executor inside the `try` block whose handler shuts the
  executor down, so that an interrupt during submission still stops what has
  started. (CodeRabbit review)
- Print messages to standard error in a command whose standard output is
  data, such as JSON. (CodeRabbit review)
- Expect a field of recorded results to be missing, null or of another type,
  and leave such a value out of a report instead of failing.
  (CodeRabbit and Copilot reviews)
- Check supplied inputs after the selection is applied, so that an input the
  run does not use cannot fail it. (Copilot review)
- When validating data, check each value's type as well as its presence; a
  truthiness test accepts a string where a list is required.
  (Copilot and CodeRabbit reviews)

## Python tests

- Inside `assertRaises`, keep only the call that is expected to raise, and
  prepare its arguments before the block. (SonarCloud `python:S5778`)
- A test that asserts terminal output sets the terminal itself: `TERM` in
  the environment, and `no_color=False` on a Rich console. It must pass
  whatever `TERM` and `NO_COLOR` the caller has set. (CodeRabbit review)

## Scala

- Never call `get` on an `Option`. In a test, read it with `value` from
  ScalaTest's `OptionValues`, which fails the test when the option is
  empty; elsewhere, handle the empty case.
  (Codacy ScalaMeta Pro `Custom_Scala_GetCalls`)
- Name the elements of a tuple in a pattern, such as `case (plan, _)`,
  instead of reading them by position with `_1`.
  (Codacy ScalaMeta Pro `Custom_Scala_NameResultsAndParameters`)
- Name a method without repeating the name of the object, class or trait
  that defines it. (Codacy ScalaMeta Pro `Custom_Scala_ProhibitObjectName`)

## Markdown

- Wrap lines to the length that markdownlint allows; the existing documents
  show it. (Codacy markdownlint `MD013`)
- Start a new document the way this one starts: the licence comment, then
  the comment that switches off the heading-structure rule.
  (Codacy markdownlint `MD043`)
- Give every heading in a document its own text. Before adding a section,
  check whether the document already has one with that name, and add to it.
  (Codacy markdownlint `MD024`)

## False positives

Fix an accurate finding in the code. Suppress a finding only when it is a
false positive, on the line that the tool reports, with the marker of the
tool that reports it:

- Bandit, which Codacy runs, reads `# nosec` followed by its rule, such as
  `# nosec B603`.
- SonarCloud reads `# NOSONAR`.

Each tool ignores the other's marker. A line that both report carries both
markers in one comment, Bandit's first.

Codacy ScalaMeta Pro reads no marker. Write the line another way that its
rule does not match and that behaves the same. Never ignore a finding in
the web interface of a tool.

These findings have been false positives here:

- A `subprocess` call that passes its arguments as a list, without a shell.
  (Bandit `B404` on the import, `B603` on the call)
- A string beside a word that resembles a password, such as the verdict
  `PASS` used as a dictionary key. (Bandit `B105`)
- A launcher that forwards its own command-line arguments to a child process
  as a list. (SonarCloud `pythonsecurity:S8705`)
- A `get` call on a type that is not an `Option`, such as `AtomicInteger`,
  which has `intValue` for the same result.
  (Codacy ScalaMeta Pro `Custom_Scala_GetCalls`)
