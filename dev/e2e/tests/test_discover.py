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

import contextlib
import io
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

from discover import discover, select_binaries


class DiscoveryTests(unittest.TestCase):
    def test_binary_selection_preserves_variants_scala_filters_and_unique_sorted_names(self) -> None:
        names = (
            "spark-3.5.8-bin-hadoop3-scala2.13.tgz",
            "spark-3.5.8-bin-hadoop3.tgz",
            "spark-3.5.8-bin-hadoop3-scala-2.13.tgz",
            "spark-3.5.8-bin-hadoop3-scala2.13.tgz",
            "spark-3.5.8-bin-without-hadoop-scala2.13.tgz",
            "spark-3.5.8.tgz",
            "spark-3.5.7-bin-hadoop3-scala2.13.tgz",
            "folder/spark-3.5.8-bin-hadoop3-scala2.13.tgz",
            "spark-3.5.8-bin-hadoop3-scala2.13.tgz.sha512",
        )
        html = "".join(f'<a href="{name}">{name}</a>' for name in names)
        self.assertEqual(select_binaries(html, "3.5.8", "2.12"), ["spark-3.5.8-bin-hadoop3.tgz"])
        self.assertEqual(select_binaries(html, "3.5.8", "2.13"), [
            "spark-3.5.8-bin-hadoop3-scala-2.13.tgz",
            "spark-3.5.8-bin-hadoop3-scala2.13.tgz",
        ])

    def test_binary_selection_ignores_long_malformed_links(self) -> None:
        for malformed in (
            '<a href="' + "dummy-bin-" * 20_000 + '">',
            '<a href="' + "dummy-bin-" * 20_000 + '.tgz/">',
            '<a href="' + "dummy-bin-" * 20_000,
        ):
            with self.subTest(length=len(malformed)):
                self.assertEqual(select_binaries(malformed, "3.5.8", "2.13"), [])

    def test_discovery_reuses_one_version_listing_and_keeps_non_404_errors(self) -> None:
        archive = "https://archive.apache.org/dist/spark/"
        current = "https://downloads.apache.org/spark/"
        base = archive + "spark-3.5.10/"
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        dist = Path(temporary)
        for scala in ("2.12", "2.13"):
            (dist / f"spark-3.5-spline-agent-bundle_{scala}-1.0.jar").touch()
        indexes = {
            archive: '<a href="spark-3.5.9/">old</a>',
            current: '<a href="spark-3.5.10/">latest</a>',
            base: (
                '<a href="spark-3.5.10-bin-hadoop3.tgz">2.12</a>'
                '<a href="spark-3.5.10-bin-hadoop3-scala2.13.tgz">2.13</a>'
            ),
        }
        with patch("discover.read_index", side_effect=indexes.__getitem__) as read:
            result = discover(dist)
        self.assertEqual(len(result["distributions"]), 2)
        self.assertEqual([call.args[0] for call in read.call_args_list], [archive, current, base])
        error = urllib.error.HTTPError(base, 503, "Synthetic unavailable server", {}, io.BytesIO())
        with patch("discover.read_index", side_effect=[indexes[archive], indexes[current], error]) as read, \
                self.assertRaises(urllib.error.HTTPError) as raised:
            discover(dist)
        self.assertIs(raised.exception, error)
        self.assertEqual(read.call_count, 3)

    def test_skipped_combinations_and_unsupported_bundle_versions_keep_standard_output_clean(self) -> None:
        archive = "https://archive.apache.org/dist/spark/"
        current = "https://downloads.apache.org/spark/"
        dist = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name in ("2.12-1.0", "2.13-1.0", "2.12-1.0+build"):
            (dist / f"spark-3.5-spline-agent-bundle_{name}.jar").touch()
        indexes = {
            archive: '<a href="spark-3.5.10/">latest</a>', current: "",
            archive + "spark-3.5.10/": '<a href="spark-3.5.10-bin-hadoop3.tgz">2.12</a>',
        }
        output, errors = io.StringIO(), io.StringIO()
        with patch("discover.read_index", side_effect=indexes.__getitem__), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            result = discover(dist)
        self.assertEqual(
            [Path(row["bundle"]).name for row in result["distributions"]],
            ["spark-3.5-spline-agent-bundle_2.12-1.0.jar"],
        )
        self.assertEqual(output.getvalue(), "")
        self.assertIn("Skipping Spark 3.5.10 / Scala 2.13", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
