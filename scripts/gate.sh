#!/usr/bin/env bash
# The land gate (land.toml): a fast filter of seconds before a push to main,
# chosen by the paths the landing changes. CI on main runs the full checks on
# Linux and macOS (.github/workflows/engine.yml).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

changed=$(git diff --name-only origin/main...HEAD)

if grep -qE '^(rust/|scripts/(gate|rust-checks)\.sh$)' <<<"$changed"; then
	scripts/rust-checks.sh gate
fi

if grep -qE '(\.go|^go\.mod|^go\.sum)$' <<<"$changed"; then
	go build ./...
fi
