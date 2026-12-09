#!/usr/bin/env bash
#
# pkg-config consumer test for an installed pico WT component.
#
# Proves a plain external C program (no CMake) can compile, link, and run
# using `pkg-config --cflags --libs <component>` from the installed prefix,
# with an application-owned runtime search path for that temporary prefix.
# This is the Meson/autotools consumption path. Installs a BUILD_HTTP
# picoquic + libmoq to a temp prefix and builds the consumer against it
# with the installed picoquic (no MOQ_PICOQUIC_SOURCE_DIR, no source-tree
# includes).
#
# Args:
#   1  cmake executable
#   2  pkg-config package(s): a single package (e.g. libmoq5-pico-wt,
#      libmoq5-pico-wt-managed, or libmoq) OR a space-separated list passed
#      as one arg (e.g. "libmoq5-pico-wt-managed libmoq" for the verifier
#      cross-link). pkg-config resolves multiple packages in one call.
#   3  consumer .c source (reuses the CMake consumer's main.c)
#   4  libmoq build dir (already built)
#   5  picoquic source dir
#   6  picotls prefix (…/picotls/build)
#   7  C compiler
#   8  C flags        (forwarded so ASAN parent → ASAN consumer)
#   9  exe linker flags
#  10  build type
#  11  openssl root   (may be empty)
#  12  work dir       (created fresh; removed on success unless retained below)
#  13  install libdir (CMAKE_INSTALL_LIBDIR: lib, lib64, lib/<arch>, …)
#  14  test-owned toolchain/rules preload (required)
# Test-only: MOQ_TEST_KEEP_WORK=1 retains successful work and prints its path.
# Unset or any other value preserves the default success cleanup.
set -euo pipefail

CMAKE="$1"; COMPONENT="$2"; CONSUMER_SRC="$3"; LIBMOQ_BUILD="$4"
PICOQUIC_SRC="$5"; PICOTLS_PREFIX="$6"; CC="$7"; CFLAGS="$8"; LDFLAGS="$9"
BUILD_TYPE="${10}"; OPENSSL_ROOT="${11}"; WORK="${12}"; LIBDIR="${13}"
# Final argument: test-owned toolchain/rules preload, not installed metadata.
ABI_PRELOAD="${14}"

P="$WORK/prefix"
PQB="$WORK/pq-build"

if [ -z "$PICOTLS_PREFIX" ]; then
    PICOTLS_PREFIX="$(cd "$PICOQUIC_SRC/../picotls/build" && pwd)"
fi
# picotls as picoquic's child build looks for it: an installed prefix keeps
# headers and libraries in include/ and lib/; a checkout build directory
# holds the libraries itself, with the headers in ../include.
if [ -f "$PICOTLS_PREFIX/include/picotls.h" ] && [ -d "$PICOTLS_PREFIX/lib" ]; then
    PTLS_SRC="$PICOTLS_PREFIX"; PTLS_LIB="$PICOTLS_PREFIX/lib"
else
    PTLS_SRC="$(dirname "$PICOTLS_PREFIX")"; PTLS_LIB="$PICOTLS_PREFIX"
fi

if ! command -v pkg-config >/dev/null 2>&1; then
    echo "FAIL: pkg-config not found"; exit 1
fi

rm -rf "$WORK"; mkdir -p "$WORK"

ossl_arg=()
if [ -n "$OPENSSL_ROOT" ]; then
    ossl_arg=(-DOPENSSL_ROOT_DIR="$OPENSSL_ROOT")
fi

echo "== 1. install picoquic (BUILD_HTTP=ON) -> $P =="
"$CMAKE" -C "$ABI_PRELOAD" -S "$PICOQUIC_SRC" -B "$PQB" \
    -DBUILD_HTTP=ON -DBUILD_DEMO=OFF -DBUILD_PQBENCH=OFF \
    -DBUILD_PICO_SIM=OFF -Dpicoquic_BUILD_TESTS=OFF -DBUILD_LOGLIB=ON \
    -DCMAKE_INSTALL_PREFIX="$P" \
    -DPTLS_PREFIX="$PTLS_SRC" \
    -DPTLS_INCLUDE_DIR="$PTLS_SRC/include" \
    -DCMAKE_LIBRARY_PATH="$PTLS_LIB" \
    "${ossl_arg[@]}" \
    -DCMAKE_C_COMPILER="$CC" \
    -DCMAKE_BUILD_TYPE="$BUILD_TYPE"
"$CMAKE" --build "$PQB"
"$CMAKE" --install "$PQB"

echo "== 2. install libmoq -> $P =="
"$CMAKE" --install "$LIBMOQ_BUILD" --prefix "$P"

echo "== 3. resolve $COMPONENT via pkg-config (prefix only) =="
export PKG_CONFIG_PATH="$P/$LIBDIR/pkgconfig"
if ! pkg-config --exists "$COMPONENT"; then
    echo "FAIL: pkg-config could not find $COMPONENT in $PKG_CONFIG_PATH"
    exit 1
fi
PC_CFLAGS="$(pkg-config --cflags "$COMPONENT")"
PC_LIBS="$(pkg-config --libs "$COMPONENT")"
echo "   cflags: $PC_CFLAGS"
echo "   libs:   $PC_LIBS"

# Guard: no source-tree include must leak through pkg-config cflags.
# read decodes pkg-config's backslash escapes without evaluating shell code.
# Compare complete paths: /pico must not also match /out/picoquic/include.
pc_flags=()
read -a pc_flags <<< "$PC_CFLAGS"
for pc_flag in ${pc_flags[@]+"${pc_flags[@]}"}; do
    case "$pc_flag" in
        -I*) pc_path=${pc_flag#-I};;
        -isystem*) pc_path=${pc_flag#-isystem};;
        -iquote*) pc_path=${pc_flag#-iquote};;
        -idirafter*) pc_path=${pc_flag#-idirafter};;
        *) pc_path=$pc_flag;;
    esac
    pc_root=${PICOQUIC_SRC%/}
    case "$pc_path" in
        "$pc_root"|"$pc_root"/*)
            echo "FAIL: pkg-config cflags leak a picoquic source-tree path"; exit 1;;
    esac
done

echo "== 4. compile + link with pkg-config and an explicit runtime search path =="
OUT="$WORK/consumer"
# pkg-config supplies build metadata, not the application's loader policy.
# Keep the temporary install location out of the installed .pc files.
runtime_flags=()
case "$(uname -s)" in
    Darwin|Linux) runtime_flags=("-Wl,-rpath,$P/$LIBDIR");;
esac
# Intentionally no -I beyond pkg-config's, and no source dirs.
# shellcheck disable=SC2086
"$CC" $CFLAGS "$CONSUMER_SRC" $PC_CFLAGS $PC_LIBS $LDFLAGS "${runtime_flags[@]}" -o "$OUT"

echo "== 5. run consumer =="
# The consumer owns the loader path for this temporary install. On Linux,
# an executable's RUNPATH does not cover transitive shared dependencies.
# Keep caller-provided dependency directories after the installed libraries.
LD_LIBRARY_PATH="$P/$LIBDIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" "$OUT"

echo "== pkg-config consumer ($COMPONENT) OK =="
if [[ "${MOQ_TEST_KEEP_WORK:-0}" == 1 ]]; then
    printf 'MOQ_TEST_RETAINED_WORK=%s\n' "$WORK"
else
    rm -rf "$WORK"
fi
