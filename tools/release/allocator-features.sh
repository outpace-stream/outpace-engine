#!/bin/sh
# Print the Cargo arguments that select the shipped global allocator for a target, for example:
#
#   cargo build --release -p ace-engine --bin outpace --target "$TARGET" \
#     $(sh tools/release/allocator-features.sh "$TARGET")
#
# With no argument it describes the host. Outpace builds use Rust's system allocator unless an
# `allocator-*` feature is enabled (crates/ace-engine/src/main.rs); this is the one place that
# decides which allocator each shipped binary links:
#
# - jemalloc on 64-bit targets other than MSVC and Android, where it links and its purge
#   settings return freed memory after a stream ends;
# - the system allocator everywhere else (32-bit, Windows/MSVC, Android).
#
# `allocator-mimalloc` is available for measurement but not shipped by default yet.
set -eu

if [ "$#" -gt 1 ]; then
    echo "usage: $0 [target-triple]" >&2
    exit 2
fi

if [ "$#" -eq 1 ]; then
    cfg=$(rustc --print cfg --target "$1")
else
    cfg=$(rustc --print cfg)
fi

has() {
    printf '%s\n' "$cfg" | grep -qx "$1"
}

if has 'target_pointer_width="64"' && ! has 'target_env="msvc"' && ! has 'target_os="android"'; then
    printf '%s\n' '--features=allocator-jemalloc'
fi
