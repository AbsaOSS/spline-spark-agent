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

import csv
from pathlib import Path

from settings import SETTINGS


APPS = SETTINGS.apps
PREREQUISITES = SETTINGS.prerequisites
CSV_ROWS = (
    ("Aster", "aa", 20, 20000), ("Birch", "aa", 5, 15000), ("Cedar", "bb", 30, 12000),
    ("Delta", "zz", 50, 2000), ("Elm", "aa", 2, 500), ("Fir", "bb", 8, 5000), ("Grove", "cc", 40, 900),
)


def create_fixtures(destination: Path) -> None:
    batch = destination / "batch"
    batch.mkdir(parents=True, exist_ok=True)
    with (batch / "wikidata.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("page_title", "domain_code", "count_views", "total_response_size"))
        writer.writerows(CSV_ROWS)
    (batch / "domain.csv").write_text("d_code,d_name\naa,Alpha\nbb,Beta\n", encoding="utf-8")
    dependencies = destination / "batchWithDependencies"
    dependencies.mkdir()
    years = tuple(str(year) for year in range(2003, 2012))
    for filename, header, rows in (
        ("beerConsum.csv", ("Country", "Code", *years), (
            ("Asterland", "aa", *([100] * len(years))),
            ("Birchland", "bb", *([400] * len(years))),
            ("Cedarland", "cc", *([900] * len(years))),
        )),
        ("population.csv", ("Country Code", *(f"y{year}" for year in years)), (
            ("aa", *([1000] * len(years))), ("bb", *([2000] * len(years))),
        )),
        ("devIndicators.csv", ("Country Name", "Country Code", "Series Name", "2011 [YR2011]", "2010 [YR2010]"), (
            ("Asterland", "aa", "GDP per capita (current US$)", 2000, 1500),
            ("Birchland", "bb", "GDP per capita (current US$)", 3000, 2500),
            ("Asterland", "aa", "Dummy metric", 99, 88),
        )),
    ):
        with (dependencies / filename).open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            writer.writerows(rows)
