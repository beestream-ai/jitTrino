#!/usr/bin/env bash
# Installs RAPIDS libcudf 26.08 for CUDA 13 from NVIDIA's wheels (unpacked, nothing else installed),
# and, when sourced, puts its libraries on LD_LIBRARY_PATH.
# usage: source scripts/cudf-env.sh [dir]          (default dir: $HOME/.jittrino/cudf)
CUDF_DIR=${1:-${CUDF_DIR:-$HOME/.jittrino/cudf}}
if [ ! -s "$CUDF_DIR/ld_library_path" ]; then
    echo "Installing libcudf-cu13 26.8.* into $CUDF_DIR" >&2
    mkdir -p "$CUDF_DIR/wheels"
    python3 -m pip download --quiet --only-binary=:all: --python-version 3.12 \
        --platform manylinux_2_28_x86_64 --platform manylinux_2_17_x86_64 \
        --extra-index-url https://pypi.nvidia.com -d "$CUDF_DIR/wheels" "libcudf-cu13==26.8.*" \
        || { echo "cudf-env.sh: downloading the libcudf wheels failed" >&2; return 1 2>/dev/null || exit 1; }
    for wheel in "$CUDF_DIR"/wheels/*.whl; do
        python3 -m zipfile -e "$wheel" "$CUDF_DIR"
    done
    rm -rf "$CUDF_DIR/wheels"
    find "$CUDF_DIR" -name '*.so*' -type f -printf '%h\n' | sort -u | paste -sd: > "$CUDF_DIR/ld_library_path"
fi
export CUDF_DIR
export CUDF_LD="$(cat "$CUDF_DIR/ld_library_path")"
export LD_LIBRARY_PATH="$CUDF_LD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
