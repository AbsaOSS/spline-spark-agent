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
E2E_PYTHON ?= python3
export E2E_CACHE SPARK SCALA

SCALA_VERSIONS        := $(shell sed -n 's|^[[:space:]]*<id>scala-\([0-9.]*\)</id>.*|\1|p' pom.xml)
SCALA_BINARY_VERSION ?= $(shell sed -n 's|^[[:space:]]*<scala.binary.version>\([^<]*\)</scala.binary.version>.*|\1|p' pom.xml | head -n 1)

SCALA_TARGETS := $(addprefix scala\:,$(SCALA_VERSIONS))

# Directories of all Maven modules
MODULE_DIRS = $(shell find . -type f -name pom.xml -exec dirname {} \;)

.DEFAULT_GOAL := help
.NOTPARALLEL:
.PHONY: help clean clean\:all build build\:all scala\:restore $(SCALA_TARGETS) e2e e2e\:init e2e\:all e2e\:self-test

help:
	@echo "Usage: make <target> [SKIP_TESTS=1] [MVN_ARGS='...']"
	@echo "      MVN_ARGS defaults to '-T 1C' unless explicitly set."
	@echo "      SKIP_TESTS=1 skips test execution without replacing MVN_ARGS."
	@echo
	@echo "  clean          mvn clean (with the Scala version currently set in the POMs)"
	@echo "  clean:all      mvn clean for all modules, regardless of the current Scala version"
	@echo "  build          mvn install with the current Scala version, then collect JARs in dist/"
	@echo "  build:all      build for all Scala versions, restoring POMs after each build"
	@echo "  scala:<ver>    clean selected modules and switch POMs to Scala ($(SCALA_VERSIONS))"
	@echo "  scala:restore  restore pom.xml files from the backups made before the latest switch"
	@echo "  e2e:init       cache test tools/runtimes and generate configuration (no Spark tests)"
	@echo "  e2e:all        test supplied bundles with supported Hadoop-bundled binaries"
	@echo "  e2e:self-test  run harness regression tests (no Spark provisioning or jobs)"
	@echo "  e2e            show usage; with SPARK and/or SCALA, prepare/test selected versions"
	@echo "                e.g. make e2e SPARK=3.2-3.5 SCALA=2.12,2.13"
	@echo "                E2E_CACHE overrides the user tool cache location"
	@echo "                dev/e2e/config.toml configures JDKs, Spark workers, apps and timeouts"
	@echo
	@echo "Note: 'scala:<ver>' rewrites all pom.xml files in place."
	@echo "      Run 'make scala:restore' before switching again to restore and remove backups."
	@echo
	@echo "Example: make clean build:all SKIP_TESTS=1"

clean:
	$(MVN) clean -Pscala-$(SCALA_BINARY_VERSION) $(MVN_ARGS)

clean\:all:
	$(MVN) clean -Pall-modules $(MVN_ARGS)

build:
	$(MVN) install -Pscala-$(SCALA_BINARY_VERSION) $(MVN_ARGS) $(if $(filter 1,$(SKIP_TESTS)),-DskipTests)
	@mkdir -p dist
	@for module in $(MODULE_DIRS); do \
		for jar in "$$module"/target/*.jar; do \
			[ -f "$$jar" ] || continue; \
			case "$$jar" in */original-*) continue ;; esac; \
			cp "$$jar" dist/ || exit 1; \
		done; \
	done

e2e\:init:
	@$(E2E_PYTHON) dev/e2e/environment.py init

e2e:
ifeq ($(strip $(SPARK) $(SCALA)),)
	@echo "Usage: make e2e SPARK=<versions> [SCALA=<versions>]"
	@echo "       make e2e SCALA=<versions> [SPARK=<versions>]"
	@echo
	@echo "Versions: single (3.5), list (3.2,3.5), or inclusive range (3.2-3.5)."
	@echo "An omitted selector includes all supported versions for that selector."
	@echo "Example: make e2e SPARK=3.2-3.5 SCALA=2.12,2.13"
	@echo
	@echo "make e2e:all        prepare/test all supplied supported combinations"
	@echo "make e2e:init       prepare tools/runtimes only (accepts SPARK and SCALA)"
	@echo "make e2e:self-test  test the harness without Spark jobs"
	@echo "E2E_CACHE overrides the user tool cache location."
	@echo "Settings and progress: see dev/e2e/config.toml and dev/e2e/README.md."
else
	@$(E2E_PYTHON) dev/e2e/environment.py run
endif

e2e\:all:
	@SPARK= SCALA= $(E2E_PYTHON) dev/e2e/environment.py run

e2e\:self-test:
	@$(E2E_PYTHON) dev/e2e/environment.py self-test

scala\:restore:
	@find . -type f -name pom.xml.bkp -exec sh -c '\
		for backup do \
			mv -f "$$backup" "$${backup%.bkp}" || exit 1; \
		done' sh {} +

# Switch the Scala version in all pom.xml files.
# Selected module targets are cleaned first, as they hold artifacts of the previous Scala version.
$(SCALA_TARGETS): scala\:%:
	@backups=$$(find . -name pom.xml.bkp -print) || exit 1; \
	if [ -n "$$backups" ]; then \
		echo "POM backups already exist. Run 'make scala:restore' before switching again." >&2; \
		exit 1; \
	fi
	@$(MVN) clean -Pscala-$* $(MVN_ARGS)
	@for module in $(MODULE_DIRS); do \
		cp -p "$$module/pom.xml" "$$module/pom.xml.bkp" || exit 1; \
	done
	@$(MVN) scala-cross-build:change-version -Pscala-$*

build\:all:
	@for v in $(SCALA_VERSIONS); do \
		$(MAKE) scala\:$$v || exit 1; \
		$(MAKE) build; build_status=$$?; \
		$(MAKE) scala\:restore || exit 1; \
		[ $$build_status -eq 0 ] || exit $$build_status; \
	done
