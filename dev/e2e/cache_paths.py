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

import os
import platform
from pathlib import Path


def default_cache() -> Path:
    if platform.system() == "Darwin":
        return Path.home() / "Library" / "Caches" / "spline-spark-agent" / "e2e"
    xdg_cache = os.environ.get("XDG_CACHE_HOME", "")
    if xdg_cache and Path(xdg_cache).is_absolute():
        return Path(xdg_cache) / "spline-spark-agent" / "e2e"
    return Path.home() / ".cache" / "spline-spark-agent" / "e2e"


def cache_path() -> Path:
    override = os.environ.get("E2E_CACHE")
    return Path(override).expanduser() if override else default_cache()
