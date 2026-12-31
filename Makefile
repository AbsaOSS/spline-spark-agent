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
#

MVN      ?= mvn
MVN_ARGS ?= -T 1C
SKIP_TESTS ?= 0

SCALA_VERSIONS        := $(shell sed -n 's|^[[:space:]]*<id>scala-\([0-9.]*\)</id>.*|\1|p' pom.xml)
SCALA_DEFAULT_VERSION := $(shell sed -n 's|^[[:space:]]*<default.scala.binary.version>\([^<]*\)</default.scala.binary.version>.*|\1|p' pom.xml | head -n 1)
SCALA_BINARY_VERSION ?= $(shell sed -n 's|^[[:space:]]*<scala.binary.version>\([^<]*\)</scala.binary.version>.*|\1|p' pom.xml | head -n 1)

SCALA_TARGETS := $(addprefix scala\:,$(SCALA_VERSIONS))

# Directories of all Maven modules (used for pre-build cleaning)
MODULE_DIRS = $(shell find . -type f -name pom.xml -printf '%h\n')

.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help clean clean\:all build build\:all scala\:default $(SCALA_TARGETS)

help:
	@echo "Usage: make <target> [SKIP_TESTS=1] [MVN_ARGS='...']"
	@echo "      MVN_ARGS defaults to '-T 1C' unless explicitly set."
	@echo "      SKIP_TESTS=1 skips test execution without replacing MVN_ARGS."
	@echo
	@echo "  clean          mvn clean (with the Scala version currently set in the POMs)"
	@echo "  clean:all      mvn clean for all modules, regardless of the current Scala version"
	@echo "  build          mvn install (with the Scala version currently set in the POMs)"
	@echo "  build:all      build for all Scala versions, then restore the default ones"
	@echo "  scala:<ver>    only switch the POMs to the given Scala version ($(SCALA_VERSIONS))"
	@echo "  scala:default  restore the default Scala version specified in pom.xml ($(SCALA_DEFAULT_VERSION))"
	@echo
	@echo "Note: 'scala:<ver>' rewrites all pom.xml files in place."
	@echo "      Run 'make scala:default' to restore the default ones."
	@echo
	@echo "Example: make clean build:all SKIP_TESTS=1"

clean:
	$(MVN) clean -Pscala-$(SCALA_BINARY_VERSION) $(MVN_ARGS)

clean\:all:
	$(MVN) clean -Pall-modules $(MVN_ARGS)

build:
	$(MVN) install -Pscala-$(SCALA_BINARY_VERSION) $(MVN_ARGS) $(if $(filter 1,$(SKIP_TESTS)),-DskipTests)

scala\:default:
	$(MVN) scala-cross-build:restore-version -Pall-modules

# Switch the Scala version in all pom.xml files.
# Module target dirs are wiped first, as they hold artifacts of the previous Scala version.
$(SCALA_TARGETS): scala\:%:
	rm -rf $(addsuffix /target,$(MODULE_DIRS))
	$(MVN) scala-cross-build:change-version -Pall-modules,scala-$*

build\:all:
	@for v in $(SCALA_VERSIONS); do $(MAKE) scala\:$$v || exit 1; $(MAKE) build || exit 1; done
	@$(MAKE) scala\:default
