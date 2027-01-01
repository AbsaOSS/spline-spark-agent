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

"""Install the selected JDKs using an existing SDKMAN installation."""

import fcntl
import os
import re
import shutil
import signal
import subprocess  # nosec B404
import sys
import tempfile
from pathlib import Path

from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from settings import SETTINGS


JAVA_VERSIONS = SETTINGS.java_versions
INSTALL_TIMEOUT = SETTINGS.jdk_install_timeout
INSTALL_SCRIPT = """
source "$1" || exit
if [[ ! -d "$SDKMAN_CANDIDATES_DIR/java/$2" ]]; then
    USE=n
    sdk install java "$2" || exit
fi
home=$(sdk home java "$2") || exit
printf '\\nSPLINE_JAVA_HOME=%s\\n' "${home##*$'\\n'}"
"""


class Sdkman:
    def __init__(self) -> None:
        """Locate the caller's existing SDKMAN installation."""
        self.root = Path(os.environ.get("SDKMAN_DIR", str(Path.home() / ".sdkman"))).expanduser().resolve()
        self.init = self.root / "bin/sdkman-init.sh"
        if not self.init.is_file():
            raise ValueError("SDKMAN is required for E2E JDK provisioning; install it or set SDKMAN_DIR")

    def java(self, major: int) -> Path:
        version = JAVA_VERSIONS[major]
        with (self.root / "var" / f"spline-e2e-java-{version}.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ValueError(f"Another E2E invocation is provisioning SDKMAN Java {version}") from error
            home = (self.root / "candidates/java" / version).resolve()
            if not home.is_dir():  # an installed JDK skips SDKMAN, whose every command first polls its server
                with tempfile.TemporaryDirectory(prefix=f"spline-sdkman-{major}-") as temporary:
                    workspace = Path(temporary)
                    shutil.copytree(self.root / "src", workspace / "src")
                    for name in ("libexec", "contrib", "candidates"):
                        (workspace / name).symlink_to(self.root / name, target_is_directory=True)
                    for name in ("etc", "ext", "tmp", "var"):
                        (workspace / name).mkdir()
                    for name in ("candidates", "platform", "version", "version_native"):
                        source = self.root / "var" / name
                        if source.is_file():
                            shutil.copyfile(source, workspace / "var" / name)
                    (workspace / "etc/config").write_text(
                        "sdkman_auto_answer=true\nsdkman_auto_env=false\n"
                        "sdkman_selfupdate_feature=false\nsdkman_colour_enable=false\n"
                        "sdkman_checksum_enable=true\nsdkman_insecure_ssl=false\n"
                        "sdkman_debug_mode=false\nsdkman_auto_complete=false\n",
                        encoding="utf-8",
                    )
                    output = self._install(workspace, version)
                    matches = re.findall(r"^SPLINE_JAVA_HOME=(/.+)$", output, re.MULTILINE)
                    if len(matches) != 1:
                        raise ValueError(f"SDKMAN did not return one Java home for {version}")
                    home = Path(matches[0]).resolve()
            if not all((home / "bin" / tool).is_file() and os.access(home / "bin" / tool, os.X_OK)
                       for tool in ("java", "javac", "jar")):
                raise ValueError(f"SDKMAN Java {version} is not a full executable JDK: {home}")
            try:
                result = subprocess.run(  # nosec B603
                    [str(home / "bin/java"), "-version"], env={"PATH": os.defpath, "LANG": "C"},
                    capture_output=True, text=True, timeout=SETTINGS.jdk_version_timeout,
                )
            except subprocess.TimeoutExpired as error:
                raise ValueError(f"SDKMAN Java {version} version check timed out") from error
            match = re.search(r'version "([^"]+)"', result.stderr + result.stdout)
            if not match or not match[1].startswith("1.8." if major == 8 else f"{major}."):
                raise ValueError(f"SDKMAN Java {version} does not match Java {major}")
            if result.returncode:
                raise ValueError(f"SDKMAN Java {version} version check failed (exit {result.returncode})")
            return home

    def _install(self, workspace: Path, version: str) -> str:
        environment = {
            "HOME": str(Path.home()), "SDKMAN_DIR": str(workspace),
            "PATH": os.defpath + ":/opt/homebrew/bin:/usr/local/bin",
            "LANG": "en_US.UTF-8", "PAGER": "cat",
        }
        with subprocess.Popen(  # nosec B603
            ["bash", "--noprofile", "--norc", "-c", INSTALL_SCRIPT, "spline-sdkman", str(self.init), version],
            env=environment, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, start_new_session=True,
        ) as process:
            try:
                output, _ = process.communicate(timeout=INSTALL_TIMEOUT)
            except BaseException as error:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.communicate()
                if isinstance(error, subprocess.TimeoutExpired):
                    raise ValueError(f"SDKMAN Java {version} timed out after {INSTALL_TIMEOUT} seconds") from error
                raise
            if process.returncode:
                raise ValueError(f"SDKMAN Java {version} failed (exit {process.returncode}):\n{output.strip()}")
            return output


def prepare_java(majors: set[int]) -> dict[int, Path]:
    sdkman = Sdkman()
    homes: dict[int, Path] = {}
    interactive = sys.stderr.isatty()  # rich's live display replaces sys.stderr with a non-terminal proxy
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}:"),
        TextColumn("{task.fields[status]}"),
        TimeElapsedColumn(),
        console=Console(stderr=True),
        disable=not interactive,
        refresh_per_second=8,
    ) as progress:
        for major in sorted(majors):
            label = f"SDKMAN Java {JAVA_VERSIONS[major]}"
            if not interactive:
                print(f"Preparing {label}", flush=True)
            task = progress.add_task(label, total=None, status="preparing")
            try:
                homes[major] = sdkman.java(major)
            except BaseException as error:
                status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
                progress.update(task, total=1, completed=1, status=f"[red]{status}[/red]")
                raise
            progress.update(task, total=1, completed=1, status="[green]ready[/green]")
    return homes
