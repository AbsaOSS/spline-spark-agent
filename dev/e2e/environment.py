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

import hashlib
import json
import os
import platform
import re
import shutil
import subprocess  # nosec B404
import sys
import tarfile
import tempfile
from pathlib import Path

from cache_paths import cache_path
from public_network import GITHUB_HOSTS, open_public


def read_url(url: str) -> bytes:
    with open_public(url, timeout=120, hosts=GITHUB_HOSTS) as response:
        return response.read()


def tool_environment(cache: Path) -> dict:
    home = cache / "tool-home"
    home.mkdir(parents=True, exist_ok=True)
    return {
        "PATH": os.defpath + ":/opt/homebrew/bin:/usr/local/bin",
        "HOME": str(home), "LANG": "en_US.UTF-8",
        "UV_PYTHON_INSTALL_DIR": str(cache / "python"), "UV_CACHE_DIR": str(cache / "uv"),
    }


def python_command(cache: Path) -> str:
    for candidate in ("python3.13", "python3.12", "python3.11", sys.executable):
        executable = shutil.which(candidate)
        if executable:
            try:
                result = subprocess.run(  # nosec B603
                    [executable, "-I", "-c", "import sys; print('%d.%d' % sys.version_info[:2])"],
                    check=True, capture_output=True, text=True,
                )
            except (subprocess.CalledProcessError, OSError):
                continue
            if result.stdout.strip() in ("3.11", "3.12", "3.13"):
                return executable
    uv = shutil.which("uv") or _download_uv(cache)
    environment = tool_environment(cache)
    subprocess.run([uv, "python", "install", "3.13"], env=environment, check=True)  # nosec B603
    result = subprocess.run(  # nosec B603
        [uv, "python", "find", "--managed-python", "3.13"],
        env=environment, check=True, capture_output=True, text=True,
    )
    return result.stdout.strip()


def _download_uv(cache: Path) -> str:
    machine = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x86_64"}.get(platform.machine())
    system = {"Darwin": "apple-darwin", "Linux": "unknown-linux-gnu"}.get(platform.system())
    if not machine or not system:
        raise ValueError("Automatic Python provisioning supports macOS/Linux on arm64/x86_64")
    name = f"uv-{machine}-{system}"
    tool = cache / "tools" / name
    uv_path = tool / name / "uv"
    if uv_path.is_file():
        return str(uv_path)
    release = json.loads(read_url("https://api.github.com/repos/astral-sh/uv/releases/latest"))
    assets = {asset["name"]: asset["browser_download_url"] for asset in release["assets"]}
    archive_name = name + ".tar.gz"
    checksum = read_url(assets[archive_name + ".sha256"]).decode().split()[0]
    if not re.fullmatch(r"[a-fA-F0-9]{64}", checksum):
        raise ValueError("Invalid uv checksum")
    data = read_url(assets[archive_name])
    if hashlib.sha256(data).hexdigest() != checksum.lower():
        raise ValueError("uv archive checksum mismatch")
    _unpack_uv(data, tool)
    (tool / "provenance.json").write_text(json.dumps({
        "url": assets[archive_name], "sha256": checksum,
    }) + "\n", encoding="utf-8")
    return str(uv_path)


def _unpack_uv(data: bytes, tool: Path) -> None:
    tool.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=tool.parent) as temporary:
        root = Path(temporary)
        archive = root / "uv.tar.gz"
        archive.write_bytes(data)
        extracted = root / "unpacked"
        extracted.mkdir()
        with tarfile.open(archive) as source:
            for member in source.getmembers():
                target = (extracted / member.name).resolve()
                if not target.is_relative_to(extracted.resolve()) or not (member.isfile() or member.isdir()):
                    raise ValueError("Unsafe uv archive member")
            source.extractall(extracted)
        extracted.rename(tool)


def main() -> int:
    self_test = sys.argv[1:2] == ["self-test"]
    if self_test and len(sys.argv) != 2:
        raise ValueError("self-test does not accept additional arguments")
    cache = cache_path().resolve()
    cache.mkdir(parents=True, exist_ok=True)
    repo = Path(__file__).resolve().parents[2]
    requirements = repo / "dev/e2e/requirements.txt"
    fingerprint = hashlib.sha256(requirements.read_bytes()).hexdigest()
    venv = cache / "venv"
    ready = venv / "requirements.sha256"
    python = venv / "bin/python"
    lock = cache / ".environment.lock"
    try:
        descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise ValueError(f"Another environment initialization holds {lock}; remove only if its owner has stopped")
    try:
        os.close(descriptor)
        if not python.is_file():
            subprocess.run([python_command(cache), "-m", "venv", str(venv)], env=tool_environment(cache), check=True)  # nosec B603
        if not ready.is_file() or ready.read_text(encoding="utf-8") != fingerprint:
            subprocess.run([  # nosec B603
                str(python), "-m", "pip", "--isolated", "install", "--disable-pip-version-check",
                "-r", str(requirements),
            ], env=tool_environment(cache), check=True)
            ready.write_text(fingerprint, encoding="utf-8")
    finally:
        lock.unlink()
    if self_test:
        return subprocess.call([  # nosec B603
            str(python), "-m", "unittest", "discover",
            "-s", str(repo / "dev/e2e/tests"), "-v",
        ], cwd=repo)
    return subprocess.call([str(python), str(repo / "dev/e2e/matrix.py"), *sys.argv[1:]])  # nosec B603  # NOSONAR


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"e2e: {error}", file=sys.stderr)
        sys.exit(2)
