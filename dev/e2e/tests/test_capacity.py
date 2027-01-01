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
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import capacity
from capacity import execution_workers, host_cpus, host_memory, provisioning_workers

GIB = 1024 ** 3


class CapacityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="e2e-capacity-tests-")))
        self.cgroups = self.root / "cgroup"
        (self.cgroups / "outer/inner").mkdir(parents=True)
        self.process = self.root / "process-cgroup"
        self.process.write_text("0::/outer/inner\n", encoding="utf-8")
        self.meminfo = self.root / "meminfo"
        self.meminfo.write_text("MemTotal:       64 kB\nMemAvailable:   8388608 kB\n", encoding="utf-8")
        self.enterContext(patch.object(capacity, "CGROUP_ROOT", self.cgroups))
        self.enterContext(patch.object(capacity, "PROCESS_CGROUP", self.process))
        self.enterContext(patch.object(capacity, "MEMORY_INFO", self.meminfo))
        self.enterContext(patch("capacity.os.sched_getaffinity", return_value=set(range(16)), create=True))

    def test_workers_are_bounded_by_limit_cpus_and_memory_and_never_below_one(self) -> None:
        for limit, cpus, memory, expected in (
            (8, 12, 18 * GIB, 6), (4, 12, 18 * GIB, 4), (8, 16, 5 * GIB, 2), (8, 64, 512 * GIB, 8),
            (8, 3.5, None, 1), (8, 1, 18 * GIB, 1), (8, 16, GIB, 1),
        ):
            with self.subTest(limit=limit, cpus=cpus, memory=memory), \
                    patch("capacity.host_cpus", return_value=cpus), patch("capacity.host_memory", return_value=memory):
                self.assertEqual(execution_workers(limit)[0], expected)
        for limit, cpus, memory, host, reason in (
            (8, 12, 18 * GIB, "12 CPUs, 18 GiB free memory", "limited by CPUs, 2 per configuration"),
            (8, 16, 5 * GIB, "16 CPUs, 5 GiB free memory", "limited by free memory, 2 GiB per configuration"),
            (4, 16, 18 * GIB, "16 CPUs, 18 GiB free memory", "limited by the max_parallelism setting"),
            (8, 16, 18 * GIB, "16 CPUs, 18 GiB free memory", "limited by CPUs, 2 per configuration"),
            (8, 1.5, None, "1.5 CPUs", "limited by CPUs, 2 per configuration"),
        ):
            with self.subTest(reason=reason, cpus=cpus), \
                    patch("capacity.host_cpus", return_value=cpus), patch("capacity.host_memory", return_value=memory):
                self.assertEqual(execution_workers(limit)[1:], (host, reason))

    def test_provisioning_uses_one_worker_per_cpu_up_to_the_limit(self) -> None:
        for limit, cpus, expected in ((8, 12, 8), (8, 4, 4), (8, 2.5, 2), (8, 0.5, 1), (1, 12, 1)):
            with self.subTest(limit=limit, cpus=cpus), patch("capacity.host_cpus", return_value=cpus):
                self.assertEqual(provisioning_workers(limit), expected)

    def test_cpus_follow_affinity_and_the_tightest_container_quota(self) -> None:
        self.assertEqual(host_cpus(), 16)
        (self.cgroups / "outer/inner/cpu.max").write_text("max 100000\n", encoding="utf-8")
        self.assertEqual(host_cpus(), 16)
        (self.cgroups / "outer/cpu.max").write_text("250000 100000\n", encoding="utf-8")
        self.assertEqual(host_cpus(), 2.5)
        (self.cgroups / "cpu.max").write_text("800000 100000\n", encoding="utf-8")
        self.assertEqual(host_cpus(), 2.5)
        (self.cgroups / "outer/cpu.max").write_text("dummy 0\n", encoding="utf-8")
        self.assertEqual(host_cpus(), 8)

    def test_cpus_fall_back_to_the_processor_count_without_affinity_masks(self) -> None:
        with patch("capacity.os.sched_getaffinity", side_effect=AttributeError, create=True), \
                patch("capacity.os.cpu_count", return_value=10):
            self.assertEqual(host_cpus(), 10)
        with patch("capacity.os.sched_getaffinity", side_effect=AttributeError, create=True), \
                patch("capacity.os.cpu_count", return_value=None):
            self.assertEqual(host_cpus(), 1)

    def test_memory_is_what_is_available_reduced_by_a_container_limit(self) -> None:
        self.assertEqual(host_memory(), 8 * GIB)
        (self.cgroups / "outer/inner/memory.max").write_text("max\n", encoding="utf-8")
        self.assertEqual(host_memory(), 8 * GIB)
        (self.cgroups / "outer/memory.max").write_text(f"{3 * GIB}\n", encoding="utf-8")
        self.assertEqual(host_memory(), 3 * GIB)

    def test_container_memory_in_use_is_not_available_unless_it_is_file_cache(self) -> None:
        inner = self.cgroups / "outer/inner"
        (inner / "memory.max").write_text(f"{6 * GIB}\n", encoding="utf-8")
        (inner / "memory.current").write_text(f"{4 * GIB}\n", encoding="utf-8")
        self.assertEqual(host_memory(), 2 * GIB)
        (inner / "memory.stat").write_text(
            f"anon {GIB}\nfile {3 * GIB}\nactive_file {GIB}\ninactive_file {2 * GIB}\n", encoding="utf-8",
        )
        self.assertEqual(host_memory(), 5 * GIB)
        (self.cgroups / "outer/memory.max").write_text(f"{7 * GIB}\n", encoding="utf-8")
        (self.cgroups / "outer/memory.current").write_text(f"{6 * GIB}\n", encoding="utf-8")
        self.assertEqual(host_memory(), GIB)
        (self.cgroups / "outer/memory.current").write_text(f"{9 * GIB}\n", encoding="utf-8")
        self.assertEqual(host_memory(), 0)

    def test_memory_falls_back_to_half_the_physical_memory_or_unknown(self) -> None:
        self.meminfo.unlink()
        sizes = {"SC_PHYS_PAGES": 4 * 1024 * 1024, "SC_PAGE_SIZE": 4096}
        with patch("capacity.os.sysconf", side_effect=sizes.__getitem__):
            self.assertEqual(host_memory(), 8 * GIB)
        with patch("capacity.os.sysconf", side_effect=ValueError):
            self.assertIsNone(host_memory())
        self.meminfo.write_text("MemTotal: 64 kB\n", encoding="utf-8")
        with patch("capacity.os.sysconf", side_effect=sizes.__getitem__):
            self.assertEqual(host_memory(), 8 * GIB)

    def test_group_outside_the_namespace_or_unreadable_uses_what_is_visible(self) -> None:
        (self.cgroups / "cpu.max").write_text("400000 100000\n", encoding="utf-8")
        (self.cgroups / "outer/cpu.max").write_text("100000 100000\n", encoding="utf-8")
        self.process.write_text("0::/../outer\n", encoding="utf-8")
        self.assertEqual(host_cpus(), 4)
        self.process.unlink()
        self.assertEqual(host_cpus(), 16)


if __name__ == "__main__":
    unittest.main()
