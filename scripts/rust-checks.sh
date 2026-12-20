#!/usr/bin/env bash
# The Rust checks of rust/. "gate" is the land gate's fast filter: format, lint
# (the static rules of rust/clippy.toml included), the corpus, the fixed
# simulation seeds and a small property budget. "ci" runs the same with fresh
# seeds drawn from ATTNSYNC_SIM_SEED_BASE and a large property budget.
set -euo pipefail
cd "$(dirname "$0")/../rust"

mode=${1:?usage: rust-checks.sh gate|ci}

cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings

case "$mode" in
gate)
	PROPTEST_CASES=${PROPTEST_CASES:-64} cargo test --workspace --locked
	;;
ci)
	: "${ATTNSYNC_SIM_SEED_BASE:?ci draws fresh seeds from ATTNSYNC_SIM_SEED_BASE}"
	PROPTEST_CASES=${PROPTEST_CASES:-4096} ATTNSYNC_SIM_SEEDS=${ATTNSYNC_SIM_SEEDS:-2000} \
		cargo test --workspace --locked
	;;
*)
	echo "usage: rust-checks.sh gate|ci" >&2
	exit 2
	;;
esac
