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

"""Terminal output helpers shared by the harness entry points."""

import os
import sys
from pathlib import Path


def path_link(path: Path) -> str:
    """Show a path as a blue, underlined, clickable hyperlink on a terminal, and as plain text anywhere else."""
    if not sys.stdout.isatty() or os.environ.get("TERM") == "dumb":
        return str(path)
    # OSC 8 marks the text as a hyperlink; terminals that do not know it ignore the sequence and show the text.
    return f"\x1b]8;;{path.resolve().as_uri()}\x1b\\\x1b[4;34m{path}\x1b[24;39m\x1b]8;;\x1b\\"
