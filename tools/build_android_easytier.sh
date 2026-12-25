#!/usr/bin/env bash
# Build the bundled 16 KB page-aligned Android EasyTier FFI shared library
# (libeasytier_ffi.so) from the pinned official EasyTier release tag.
# Usage: bash tools/build_android_easytier.sh [out_jniLibs_dir] [abi ...]
# Defaults: out_jniLibs_dir="$root/build/full/jniLibs", abi="arm64-v8a".
# Cache env vars: EASYTIER_BUILD_CACHE (checkout + Cargo target dir), CARGO_HOME.
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-"$root/build/full/jniLibs"}
if (($#)); then shift; fi
if ((!$#)); then set -- arm64-v8a; fi
mkdir -p "$out"
out=$(cd "$out" && pwd)

tag=${EASYTIER_TAG:-v2.7.2}
api=${ANDROID_API:-29}
export ANDROID_NDK_ROOT=${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:?set ANDROID_NDK_HOME}}
ANDROID_NDK_ROOT=$(cd "$ANDROID_NDK_ROOT" && pwd)
prebuilts=("$ANDROID_NDK_ROOT"/toolchains/llvm/prebuilt/*)
prebuilt=${prebuilts[0]}
bin="$prebuilt/bin"
sysroot="$prebuilt/sysroot"
test -x "$bin/clang"
test -x "$bin/llvm-strip"
test -x "$bin/llvm-readelf"

command -v cargo >/dev/null || { echo "cargo is required to build libeasytier_ffi.so" >&2; exit 1; }
command -v rustup >/dev/null || { echo "rustup is required to build libeasytier_ffi.so" >&2; exit 1; }
command -v protoc >/dev/null || { echo "protoc (protobuf-compiler) is required to build libeasytier_ffi.so" >&2; exit 1; }

# Bypass EasyTier's pinned rust-toolchain.toml which omits Android cross targets.
export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-stable}
export PROTOC=${PROTOC:-$(command -v protoc)}
if [[ -z ${PROTOC_INCLUDE:-} && -d /usr/include/google/protobuf ]]; then
  export PROTOC_INCLUDE=/usr/include
fi
if [[ -z ${LIBCLANG_PATH:-} ]]; then
  libclang_so=$(find /usr/lib /usr/local/lib /opt/homebrew/opt/llvm/lib -name 'libclang.so*' -o -name 'libclang.dylib' 2>/dev/null | head -1 || true)
  if [[ -n $libclang_so ]]; then
    export LIBCLANG_PATH=$(dirname "$libclang_so")
  fi
fi

tmp_work=""
cleanup() {
  if [[ -n $tmp_work ]]; then
    rm -rf -- "$tmp_work"
  fi
}
trap cleanup EXIT

if [[ -n ${EASYTIER_BUILD_CACHE:-} ]]; then
  mkdir -p "$EASYTIER_BUILD_CACHE"
  work=$(cd "$EASYTIER_BUILD_CACHE" && pwd)
  src_dir="$work/easytier-$tag"
  export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-"$work/target"}
else
  tmp_work=$(mktemp -d)
  src_dir="$tmp_work/easytier-$tag"
fi

if [[ -d "$src_dir/.git" ]]; then
  cur_tag=$(git -C "$src_dir" describe --tags --exact-match 2>/dev/null || true)
  if [[ $cur_tag != "$tag" ]]; then
    rm -rf -- "$src_dir"
  fi
fi
if [[ ! -d "$src_dir/.git" ]]; then
  git clone --depth 1 --branch "$tag" https://github.com/EasyTier/EasyTier.git "$src_dir"
fi

resource=$("$bin/clang" -print-resource-dir)

for abi in "$@"; do
  case $abi in
    arm64-v8a)
      triple=aarch64-linux-android
      env_name=aarch64_linux_android
      upper=AARCH64_LINUX_ANDROID
      machine=AArch64
      ;;
    x86_64)
      triple=x86_64-linux-android
      env_name=x86_64_linux_android
      upper=X86_64_LINUX_ANDROID
      machine='X86-64'
      ;;
    *)
      echo "Unsupported ABI $abi" >&2
      exit 2
      ;;
  esac

  rustup target add --toolchain "$RUSTUP_TOOLCHAIN" "$triple"

  export "CC_${env_name}=$bin/${triple}${api}-clang"
  export "CXX_${env_name}=$bin/${triple}${api}-clang++"
  export "AR_${env_name}=$bin/llvm-ar"
  export "CARGO_TARGET_${upper}_LINKER=$bin/${triple}${api}-clang"
  export "CARGO_TARGET_${upper}_RUSTFLAGS=-C link-arg=-Wl,-z,max-page-size=16384 -C link-arg=-Wl,-z,common-page-size=16384"
  export "BINDGEN_EXTRA_CLANG_ARGS_${env_name}=--target=${triple}${api} --sysroot=${sysroot} -resource-dir=${resource}"

  (
    cd "$src_dir"
    cargo build -p easytier-ffi --release --target "$triple"
  )

  target_root=${CARGO_TARGET_DIR:-"$src_dir/target"}
  built="$target_root/$triple/release/libeasytier_ffi.so"
  test -f "$built"

  staging=$(mktemp -d)
  stripped="$staging/libeasytier_ffi.so"
  "$bin/llvm-strip" -o "$stripped" "$built"

  "$bin/llvm-readelf" -h -lW -d "$stripped" > "$staging/report"
  grep -Eq 'Type:[[:space:]]+DYN' "$staging/report"
  grep -Ei "Machine:.*$machine" "$staging/report"
  if grep NEEDED "$staging/report" | grep -Ev '\[lib(c|dl|log|m|android)\.so\]'; then
    echo "Unexpected NEEDED shared library in $abi libeasytier_ffi.so" >&2
    rm -rf -- "$staging"
    exit 1
  fi
  count=0
  while read -r align; do
    ((align >= 16384)) || {
      echo "LOAD segment alignment $align < 16384 in $abi libeasytier_ffi.so" >&2
      rm -rf -- "$staging"
      exit 1
    }
    count=$((count + 1))
  done < <(awk '$1=="LOAD" {print $NF}' "$staging/report")
  ((count > 0))

  mkdir -p "$out/$abi"
  install -m 755 "$stripped" "$out/$abi/libeasytier_ffi.so"
  rm -rf -- "$staging"
  echo "$abi verified EasyTier $tag FFI ET_DYN, system libraries only, $count 16 KB-aligned LOAD segments"
done
