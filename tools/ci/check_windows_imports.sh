#!/bin/sh
# Fail when a Windows executable still needs the Visual C++ runtime DLLs, which a clean
# Windows install lacks. .cargo/config.toml links the MSVC runtime statically
# (+crt-static); this guards against a build that silently drops that flag, for example
# because RUSTFLAGS was set.
#
# Usage: check_windows_imports.sh path/to/outpace.exe
set -eu

binary=${1:?usage: check_windows_imports.sh path/to/binary.exe}
[ -f "$binary" ] || { echo "error: $binary not found" >&2; exit 2; }

# Import table DLL names are plain ASCII in the PE file, so a byte search finds them.
found=$(grep -a -i -o -E 'vcruntime[0-9]+[a-z_0-9]*\.dll|msvcp[0-9]+[a-z_0-9]*\.dll|ucrtbased?\.dll|api-ms-win-crt-[a-z0-9-]+\.dll' "$binary" | sort -u || true)

if [ -n "$found" ]; then
  echo "error: $binary imports the dynamic C runtime:" >&2
  echo "$found" | sed 's/^/  /' >&2
  echo "Build with -C target-feature=+crt-static (see .cargo/config.toml)." >&2
  exit 1
fi
echo "ok: $binary does not import the dynamic C runtime"
