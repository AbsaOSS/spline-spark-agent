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

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from terminal import path_link


class PathLinkTests(unittest.TestCase):
    def test_terminal_gets_a_blue_underlined_hyperlink_to_the_absolute_path(self) -> None:
        with patch("terminal.sys.stdout.isatty", return_value=True), patch.dict("terminal.os.environ", {"TERM": "dummy"}):
            self.assertEqual(
                path_link(Path("/dummy/results dir/report.docx")),
                "\x1b]8;;file:///dummy/results%20dir/report.docx\x1b\\"
                "\x1b[4;34m/dummy/results dir/report.docx\x1b[24;39m\x1b]8;;\x1b\\",
            )
            relative = path_link(Path("dummy-results"))
            self.assertIn(f"\x1b]8;;{(Path.cwd() / 'dummy-results').as_uri()}\x1b\\", relative)
            self.assertIn("\x1b[4;34mdummy-results\x1b[24;39m", relative)

    def test_redirected_output_and_dumb_terminals_get_the_plain_path(self) -> None:
        path = Path("/dummy/results/report.docx")
        with patch("terminal.sys.stdout.isatty", return_value=False):
            self.assertEqual(path_link(path), str(path))
        with patch("terminal.sys.stdout.isatty", return_value=True), patch.dict("terminal.os.environ", {"TERM": "dumb"}):
            self.assertEqual(path_link(path), str(path))


if __name__ == "__main__":
    unittest.main()
