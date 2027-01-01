PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=paimon
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
# DuckDB 2.0 no longer derives its version from git tags; keep in sync with the duckdb submodule.
OVERRIDE_GIT_DESCRIBE ?= v2.0.1
ENABLE_EXTENSION_AUTOLOADING ?= 1
ENABLE_EXTENSION_AUTOINSTALL ?= 1

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# paimon-cpp validates third-party dependency patches with lsdiff (patchutils).
.PHONY: ensure_paimon_build_deps
configure_ci: ensure_paimon_build_deps

ensure_paimon_build_deps:
	@if ! command -v lsdiff >/dev/null 2>&1; then \
		if [ "$$(uname -s)" = "Darwin" ]; then \
			brew install patchutils; \
		elif [ "$(LINUX_CI_IN_DOCKER)" = "1" ]; then \
			if command -v dnf >/dev/null 2>&1; then \
				dnf install -y patchutils; \
			elif command -v yum >/dev/null 2>&1; then \
				yum install -y patchutils; \
			fi; \
		fi; \
	fi

# Exercise retained bindings alongside SQLLogicTests in local and CI entry points.
.PHONY: test_snapshot_binding_release test_snapshot_binding_debug test_snapshot_binding_reldebug
ifneq ($(SKIP_TESTS),1)
test_release: test_snapshot_binding_release
test_debug: test_snapshot_binding_debug
test_reldebug: test_snapshot_binding_reldebug
endif

test_snapshot_binding_release:
	cmake --build build/release --config Release --target paimon_check_snapshot_binding

test_snapshot_binding_debug:
	cmake --build build/debug --config Debug --target paimon_check_snapshot_binding

test_snapshot_binding_reldebug:
	cmake --build build/reldebug --config RelWithDebInfo --target paimon_check_snapshot_binding
