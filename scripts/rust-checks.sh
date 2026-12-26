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
	# On Linux, cross-check macOS #[cfg(target_os = "macos")] code when the
	# rustup target is installed. Clippy never links, so tiny stub cc/ar
	# scripts satisfy libsqlite3-sys's bundled build script in milliseconds
	# without needing a macOS SDK, isolated in target/cross-clippy.
	if [ "$(uname -s)" = "Linux" ] && command -v rustup >/dev/null 2>&1 \
		&& rustup target list --installed | grep -qx 'aarch64-apple-darwin'; then
		stub_dir="$(pwd)/target/cross-clippy/stub"
		mkdir -p "$stub_dir"
		cat > "$stub_dir/cc" << 'EOF'
#!/usr/bin/env bash
out=""
while [ $# -gt 0 ]; do
	case "$1" in
	-o) out="$2"; shift 2 ;;
	*) shift ;;
	esac
done
[ -n "$out" ] && : > "$out"
EOF
		cat > "$stub_dir/ar" << 'EOF'
#!/usr/bin/env bash
for a in "$@"; do
	case "$a" in
	*.a) : > "$a" ;;
	esac
done
EOF
		chmod +x "$stub_dir/cc" "$stub_dir/ar"
		CC_aarch64_apple_darwin="$stub_dir/cc" \
			AR_aarch64_apple_darwin="$stub_dir/ar" \
			RUSTC_WRAPPER="" CC_WRAPPER="" \
			cargo clippy --workspace --all-targets --locked \
				--target aarch64-apple-darwin \
				--target-dir target/cross-clippy \
				-- -D warnings
	fi
	PROPTEST_CASES=${PROPTEST_CASES:-64} cargo test --workspace --locked
	;;
ci)
	: "${ATTNSYNC_SIM_SEED_BASE:?ci draws fresh seeds from ATTNSYNC_SIM_SEED_BASE}"
	PROPTEST_CASES=${PROPTEST_CASES:-4096} ATTNSYNC_SIM_SEEDS=${ATTNSYNC_SIM_SEEDS:-2000} \
		cargo test --workspace --locked
	# Beside the Go engine, on the same operations. It needs Go, and fails without it. A seed
	# takes half a minute, so the gate leaves these out. cargo passes if a name matches no
	# test, so look for each name first.
	differential=(cargo test -p attnsync-peer --test differential --locked --)
	names=(both_engines_end_with_the_same where_the_engines_differ)
	listed=$("${differential[@]}" --ignored --list)
	for name in "${names[@]}"; do
		grep -qx "$name: test" <<<"$listed" || {
			echo "rust-checks.sh: no ignored test $name" >&2
			exit 1
		}
	done
	ATTNSYNC_SIM_SEEDS=5 "${differential[@]}" --ignored --exact --nocapture "${names[@]}"
	;;
*)
	echo "usage: rust-checks.sh gate|ci" >&2
	exit 2
	;;
esac
