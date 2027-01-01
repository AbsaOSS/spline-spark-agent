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

"""Load E2E settings from the harness's explicit TOML configuration."""

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path, PurePosixPath


@dataclass(frozen=True)
class Settings:
    java_versions: dict[int, str]
    apps: dict[str, str]
    prerequisites: dict[str, tuple[str, str]]
    provisioning_max_parallelism: int
    execution_max_parallelism: int
    network_timeout: int
    download_timeout: int
    jdk_install_timeout: int
    jdk_version_timeout: int
    job_timeout: int
    process_shutdown_timeout: int


def load_settings(path: Path) -> Settings:
    if not path.is_file():
        raise ValueError(f"E2E settings file is missing: {path}")
    try:
        with path.open("rb") as stream:
            values = tomllib.load(stream)
    except tomllib.TOMLDecodeError as error:
        raise ValueError(f"Invalid TOML in E2E settings file: {path}") from error

    java_versions = _load_java_versions(values, path)
    apps = _load_apps(values, path)
    prerequisites = _load_prerequisites(values, apps, path)
    timeouts = _mapping(values, "timeouts", path)
    provisioning = _mapping(values, "provisioning", path)
    provisioning_max_parallelism = _positive_integer(provisioning, "max_parallelism", "provisioning", path)
    execution = _mapping(values, "execution", path)
    execution_max_parallelism = _positive_integer(execution, "max_parallelism", "execution", path)
    return Settings(
        java_versions=java_versions,
        apps=apps, prerequisites=prerequisites, provisioning_max_parallelism=provisioning_max_parallelism,
        execution_max_parallelism=execution_max_parallelism,
        network_timeout=_positive_integer(timeouts, "network", "timeouts", path),
        download_timeout=_positive_integer(timeouts, "download", "timeouts", path),
        jdk_install_timeout=_positive_integer(timeouts, "jdk_install", "timeouts", path),
        jdk_version_timeout=_positive_integer(timeouts, "jdk_version", "timeouts", path),
        job_timeout=_positive_integer(timeouts, "job", "timeouts", path),
        process_shutdown_timeout=_positive_integer(timeouts, "process_shutdown", "timeouts", path),
    )


def _mapping(values: dict, name: str, path: Path) -> dict:
    value = values.get(name)
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a TOML table in {path}")
    return value


def _positive_integer(values: dict, name: str, section: str, path: Path) -> int:
    value = values.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{section}.{name} must be a positive integer in {path}")
    return value


def _load_java_versions(values: dict, path: Path) -> dict[int, str]:
    java_versions = _mapping(values, "java_versions", path)
    if set(java_versions) != {"8", "11", "17"} or any(
        not isinstance(version, str) or not re.fullmatch(rf"{major}\.[A-Za-z0-9.+_-]+", version)
        for major, version in java_versions.items()
    ):
        raise ValueError(f"java_versions must provide SDKMAN identifiers for Java 8, 11 and 17 in {path}")
    return {int(major): version for major, version in java_versions.items()}


def _load_apps(values: dict, path: Path) -> dict[str, str]:
    apps = _mapping(values, "apps", path)
    if not apps or any(
        not re.fullmatch(r"[A-Za-z]\w*", name, flags=re.ASCII)
        or not isinstance(class_name, str)
        or not re.fullmatch(r"[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+", class_name)
        for name, class_name in apps.items()
    ):
        raise ValueError(f"apps must map job names to fully qualified Java/Scala classes in {path}")
    return apps


def _load_prerequisites(values: dict, apps: dict[str, str], path: Path) -> dict[str, tuple[str, str]]:
    prerequisites: dict[str, tuple[str, str]] = {}
    order = {name: index for index, name in enumerate(apps)}
    for consumer, prerequisite in _mapping(values, "prerequisites", path).items():
        if not isinstance(prerequisite, list) or len(prerequisite) != 2 or not all(
            isinstance(value, str) for value in prerequisite
        ):
            raise ValueError(f"prerequisites must contain [producer, output path] pairs in {path}")
        producer, source = prerequisite
        if consumer not in order or producer not in order or order[producer] >= order[consumer]:
            raise ValueError(f"prerequisites requires each producer before its consumer in apps in {path}")
        output = PurePosixPath(source)
        if not output.parts or output.is_absolute() or ".." in output.parts:
            raise ValueError(f"prerequisites output paths must be relative to data/output in {path}")
        prerequisites[consumer] = (producer, source)
    return prerequisites


SETTINGS = load_settings(Path(__file__).resolve().with_name("config.toml"))
