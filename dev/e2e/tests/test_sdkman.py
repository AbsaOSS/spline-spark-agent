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

import fcntl
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from rich.console import Console

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sdkman import JAVA_VERSIONS, Sdkman, prepare_java


FAKE_INIT = """
source "$SDKMAN_DIR/etc/config"
export SDKMAN_CANDIDATES_DIR="$SDKMAN_DIR/candidates"
while IFS= read -r script; do source "$script"; done < <(find "$SDKMAN_DIR/src" "$SDKMAN_DIR/ext" -type f -name 'sdkman-*.sh')
"""

FAKE_SDK = """
sdk() {
    local version="$3"
    local home="$SDKMAN_CANDIDATES_DIR/java/$version"
    if [[ "$1" == install ]]; then
        [[ "$USE" == n && "$sdkman_auto_answer" == true ]] || return 9
        mkdir -p "$SDKMAN_DIR/tmp/out"
        printf '%s\\n' "$SDKMAN_DIR" > "$SDKMAN_CANDIDATES_DIR/workspace-$version"
        touch "$SDKMAN_CANDIDATES_DIR/started-$version"
        printf '%s\\n' "$version" >> "$SDKMAN_CANDIDATES_DIR/install-order"
        mkdir -p "$home/bin"
        for tool in java javac jar; do
            printf '#!/bin/sh\\nexit 0\\n' > "$home/bin/$tool"
            chmod +x "$home/bin/$tool"
        done
        local release="${version%%-amzn}"
        [[ "$version" == 8.* ]] && release=1.8.0_514
        printf '#!/bin/sh\\nprintf '\\''openjdk version "%%s"\\\\n'\\'' %s >&2\\n' "$release" > "$home/bin/java"
    elif [[ "$1" == home ]]; then
        printf '%s\\n' "$home"
    else
        return 11
    fi
}
"""


class SdkmanTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = self.enterContext(tempfile.TemporaryDirectory(prefix="sdkman-tests-"))
        self.root = Path(temporary) / "fake sdkman"
        for name in ("bin", "src", "ext", "libexec", "contrib", "var", "etc", "tmp", "candidates/java"):
            (self.root / name).mkdir(parents=True, exist_ok=True)
        self.init = self.root / "bin/sdkman-init.sh"
        self.init.write_text(FAKE_INIT, encoding="utf-8")
        (self.root / "src/sdkman-main.sh").write_text(FAKE_SDK, encoding="utf-8")
        (self.root / "var/platform").write_text("dummy-platform\n", encoding="utf-8")
        (self.root / "var/candidates").write_text("java\n", encoding="utf-8")
        self.enterContext(patch.dict(os.environ, {"SDKMAN_DIR": str(self.root), "TERM": "xterm"}))

    def test_installations_are_sequential_and_preserve_shared_state(self) -> None:
        candidates = self.root / "candidates"
        current = candidates / "java/current"
        current.symlink_to("dummy-default")
        shared_output = self.root / "tmp/out"
        shared_output.mkdir()
        (shared_output / "dummy.txt").write_text("untouched", encoding="utf-8")
        config = self.root / "etc/config"
        config.write_text("dummy user configuration\n", encoding="utf-8")
        homes = prepare_java({8, 11, 17})
        self.assertEqual(set(homes), {8, 11, 17})
        self.assertEqual(
            (candidates / "install-order").read_text(encoding="utf-8").splitlines(),
            [JAVA_VERSIONS[major] for major in (8, 11, 17)],
        )
        workspaces = [
            Path((candidates / f"workspace-{version}").read_text(encoding="utf-8").strip())
            for version in JAVA_VERSIONS.values()
        ]
        self.assertEqual(len(set(workspaces)), 3)
        self.assertTrue(all(not workspace.exists() for workspace in workspaces))
        self.assertEqual(os.readlink(current), "dummy-default")
        self.assertEqual((shared_output / "dummy.txt").read_text(encoding="utf-8"), "untouched")
        self.assertEqual(config.read_text(encoding="utf-8"), "dummy user configuration\n")
        for major, home in homes.items():
            self.assertEqual(home, (candidates / "java" / JAVA_VERSIONS[major]).resolve())
        for marker in candidates.glob("started-*"):
            marker.unlink()
        self.assertEqual(prepare_java({8, 11, 17}), homes)
        self.assertEqual(list(candidates.glob("started-*")), [])
        self.assertEqual(len((candidates / "install-order").read_text(encoding="utf-8").splitlines()), 3)

    def test_missing_sdkman_fails_with_actionable_error(self) -> None:
        self.init.unlink()
        with self.assertRaisesRegex(ValueError, "SDKMAN is required"):
            prepare_java({17})

    def test_interactive_preparation_shows_activity_elapsed_time_and_ready_state(self) -> None:
        output = io.StringIO()
        console = Console(file=output, force_terminal=True, width=120)
        with patch("sdkman.Console", return_value=console), \
                patch("sdkman.sys.stderr.isatty", return_value=True):
            homes = prepare_java({17})
            self.assertEqual(prepare_java({17}), homes)
        rendered = output.getvalue()
        self.assertIn(f"SDKMAN Java {JAVA_VERSIONS[17]}: preparing", rendered)
        self.assertNotIn("Preparing SDKMAN", rendered)
        self.assertIn("ready", rendered)
        self.assertIn("0:00:", rendered)
        self.assertIn("\x1b[?25h", rendered)
        self.assertEqual(
            (self.root / "candidates/install-order").read_text(encoding="utf-8").splitlines(),
            [JAVA_VERSIONS[17]],
        )

    def test_interactive_failure_stops_spinner_without_hiding_installer_error(self) -> None:
        self.init.write_text('sdk() { echo "dummy failure"; return 7; }\n', encoding="utf-8")
        output = io.StringIO()
        console = Console(file=output, force_terminal=True, width=120)
        with patch("sdkman.Console", return_value=console), \
                patch("sdkman.sys.stderr.isatty", return_value=True):
            with self.assertRaisesRegex(ValueError, r"failed \(exit 7\)") as error:
                prepare_java({11, 17})
        self.assertIn("dummy failure", str(error.exception))
        rendered = output.getvalue()
        self.assertIn("failed", rendered)
        self.assertNotIn("ready", rendered)
        self.assertNotIn(JAVA_VERSIONS[17], rendered)
        self.assertIn("\x1b[?25h", rendered)

    def test_redirected_preparation_keeps_plain_messages_without_terminal_controls(self) -> None:
        output = io.StringIO()
        console = Console(file=output, force_terminal=False)
        with patch("sdkman.Console", return_value=console), \
                patch("sdkman.sys.stderr.isatty", return_value=False), \
                patch("sdkman.sys.stdout", output):
            prepare_java({17})
        rendered = output.getvalue()
        self.assertIn(f"Preparing SDKMAN Java {JAVA_VERSIONS[17]}", rendered)
        self.assertNotIn("\x1b", rendered)

    def test_installer_failure_is_reported_and_workspace_is_cleaned(self) -> None:
        self.init.write_text('sdk() { echo "dummy failure"; return 7; }\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"failed \(exit 7\).*") as error:
            prepare_java({17})
        self.assertIn("dummy failure", str(error.exception))
        self.assertFalse((self.root / "candidates/java" / JAVA_VERSIONS[17]).exists())

    def test_installed_jdk_is_validated_without_invoking_sdkman(self) -> None:
        homes = prepare_java({17})
        self.init.write_text('sdk() { echo "dummy failure"; return 7; }\n', encoding="utf-8")
        self.assertEqual(prepare_java({17}), homes)
        with self.assertRaisesRegex(ValueError, r"failed \(exit 7\)"):
            prepare_java({11})

    def test_incomplete_or_wrong_major_installed_jdk_is_rejected(self) -> None:
        home = Sdkman().java(17)
        (home / "bin/javac").unlink()
        with self.assertRaisesRegex(ValueError, "not a full executable JDK"):
            prepare_java({17})
        (home / "bin/javac").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        (home / "bin/javac").chmod(0o755)
        (home / "bin/java").write_text('#!/bin/sh\necho \'openjdk version "11.0.1"\' >&2\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "does not match Java 17"):
            prepare_java({17})

    def test_overlapping_harness_install_of_same_version_is_rejected(self) -> None:
        path = self.root / "var" / f"spline-e2e-java-{JAVA_VERSIONS[17]}.lock"
        with path.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(ValueError, "Another E2E invocation"):
                prepare_java({17})

    def test_timeout_fails_and_cleans_workspace(self) -> None:
        self.init.write_text('sdk() { sleep 30; }\n', encoding="utf-8")
        with patch("sdkman.INSTALL_TIMEOUT", 0.1):
            with self.assertRaisesRegex(ValueError, "timed out"):
                prepare_java({17})


if __name__ == "__main__":
    unittest.main()
