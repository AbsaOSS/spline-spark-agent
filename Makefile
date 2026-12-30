# ------------------------------------------------------------------------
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
# ------------------------------------------------------------------------
#
# THIS MAKEFILE IS INTENDED FOR LOCAL DEV USAGE ONLY
#
# Convenience shortcuts for the most common Maven commands.
# See also `build-all.sh` (cross-build for all supported Scala versions).
#

MVN      ?= mvn
MVN_ARGS ?=

SCALA_VERSIONS        := 2.11 2.12 2.13
DEFAULT_SCALA_VERSION := 2.12
SCALA_BINARY_VERSION ?= $(shell sed -n 's|^[[:space:]]*<scala.binary.version>\([^<]*\)</scala.binary.version>.*|\1|p' pom.xml | head -n 1)

SCALA_TARGETS := $(addprefix scala\:,$(SCALA_VERSIONS))
BUILD_TARGETS := $(addprefix build\:,$(SCALA_VERSIONS))

# Directories of all Maven modules (used for pre-build cleaning)
MODULE_DIRS = $(shell find . -type f -name pom.xml -printf '%h\n')

.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help clean build build\:all $(SCALA_TARGETS) $(BUILD_TARGETS)

help:
	@echo "Usage: make <target> [MVN_ARGS='...']"
	@echo
	@echo "  clean          mvn clean"
	@echo "  build          mvn install (with the Scala version currently set in the POMs)"
	@echo "  build:2.11     switch the POMs to Scala 2.11 and mvn install -Pscala-2.11"
	@echo "  build:2.12     switch the POMs to Scala 2.12 and mvn install -Pscala-2.12"
	@echo "  build:2.13     switch the POMs to Scala 2.13 and mvn install -Pscala-2.13"
	@echo "  build:all      build for all Scala versions, then restore the default ones"
	@echo "  scala:<ver>    only switch the POMs to the given Scala version (2.11|2.12|2.13)"
	@echo
	@echo "Note: 'scala:<ver>' rewrites all pom.xml files in place."
	@echo "      Run 'make scala:$(DEFAULT_SCALA_VERSION)' to restore the default ones."
	@echo
	@echo "Example: make clean build:2.13 MVN_ARGS='-DskipTests -T 1C'"

clean:
	$(MVN) clean $(MVN_ARGS)

build:
	$(MVN) install -Pscala-$(SCALA_BINARY_VERSION) $(MVN_ARGS)

# Switch the Scala version in all pom.xml files.
# Module target dirs are wiped first, as they hold artifacts of the previous Scala version.
$(SCALA_TARGETS): scala\:%:
	rm -rf $(addsuffix /target,$(MODULE_DIRS))
	$(MVN) scala-cross-build:change-version -Pscala-$*

$(BUILD_TARGETS): build\:%: scala\:%
	$(MVN) install -Pscala-$* $(MVN_ARGS)

build\:all:
	@for v in $(SCALA_VERSIONS); do $(MAKE) build\:$$v || exit 1; done
	@$(MAKE) scala\:$(DEFAULT_SCALA_VERSION)
