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

"""Size test concurrency to what this host can run without starving the jobs."""

import os
import re
from pathlib import Path

JOB_CPUS = 2  # cores a running Spark job keeps busy: its JIT and GC threads work beside the single task thread
JOB_MEMORY = 2 * 1024 ** 3  # a 1 GiB driver heap plus JVM overhead
CGROUP_ROOT = Path("/sys/fs/cgroup")
PROCESS_CGROUP = Path("/proc/self/cgroup")
MEMORY_INFO = Path("/proc/meminfo")


def execution_workers(limit: int) -> tuple[int, str, str]:
    """Choose how many configurations to test at once; describe the host and name what limits the choice."""
    cpus, memory = host_cpus(), host_memory()
    bounds = {f"limited by CPUs, {JOB_CPUS} per configuration": max(1, int(cpus // JOB_CPUS))}
    host = f"{cpus:g} CPUs"
    if memory is not None:
        bounds[f"limited by free memory, {JOB_MEMORY // 1024 ** 3} GiB per configuration"] = max(1, memory // JOB_MEMORY)
        host += f", {memory / 1024 ** 3:.0f} GiB free memory"
    bounds["limited by the max_parallelism setting"] = limit
    reason = min(bounds, key=bounds.__getitem__)  # the host's limits are named first when several are equally tight
    return bounds[reason], host, reason


def provisioning_workers(limit: int) -> int:
    """Choose how many Spark runtimes to prepare at once: one per CPU, as each is a single stream of hashing."""
    return max(1, min(limit, int(host_cpus())))


def host_cpus() -> float:
    """Count the CPUs this process may use: its affinity mask, reduced by any container CPU quota."""
    try:
        cpus: float = len(os.sched_getaffinity(0))
    except AttributeError:  # macOS has no affinity masks
        cpus = os.cpu_count() or 1
    for value in _cgroup_values("cpu.max"):
        quota, _, period = value.partition(" ")
        if quota.isdigit() and period.isdigit() and int(period):
            cpus = min(cpus, int(quota) / int(period))
    return cpus


def host_memory() -> int | None:
    """Estimate the bytes jobs may use: available memory on Linux, half the physical memory elsewhere."""
    try:
        memory = int(re.search(r"^MemAvailable:\s+(\d+) kB", MEMORY_INFO.read_text(encoding="utf-8"), re.MULTILINE)[1]) * 1024
    except (OSError, TypeError):
        try:
            memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") // 2
        except (ValueError, OSError):
            return None
    return min([memory, *_cgroup_free_memory()])


def _cgroup_free_memory() -> list[int]:
    """List the bytes left in each memory-limited cgroup of this process: its limit less what it cannot reclaim."""
    free = []
    for directory in _cgroup_directories():
        limit = _control(directory, "memory.max")
        if limit.isdigit():
            free.append(max(0, int(limit) - _unreclaimable_memory(directory)))
    return free


def _unreclaimable_memory(directory: Path) -> int:
    """Count the bytes a cgroup holds besides its file cache, which the kernel drops when memory runs short."""
    used = _control(directory, "memory.current")
    cached = re.findall(r"^(?:active|inactive)_file (\d+)$", _control(directory, "memory.stat"), re.MULTILINE)
    return max(0, int(used) - sum(map(int, cached))) if used.isdigit() else 0


def _cgroup_values(name: str) -> list[str]:
    """Read one cgroup v2 control file from this process's group and each of its ancestors."""
    return [value for directory in _cgroup_directories() if (value := _control(directory, name))]


def _cgroup_directories() -> list[Path]:
    """List the cgroup v2 directory of this process and each of its ancestors, nearest first."""
    try:
        group = PROCESS_CGROUP.read_text(encoding="utf-8").strip().rpartition("::")[2]
    except OSError:
        return []
    directory = CGROUP_ROOT / group.lstrip("/")
    if ".." in directory.parts:  # the group lies outside this cgroup namespace
        directory = CGROUP_ROOT
    group_path = directory.relative_to(CGROUP_ROOT)
    return [CGROUP_ROOT / path for path in (group_path, *group_path.parents)]


def _control(directory: Path, name: str) -> str:
    """Read one control file of a cgroup; a file that is missing or unreadable reads as empty."""
    try:
        return (directory / name).read_text(encoding="utf-8").strip()
    except OSError:
        return ""
