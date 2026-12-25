#!/usr/bin/env bash
# Build the bundled Android aria2c PIE executable. Pass an output directory
# followed by one or more NDK ABI names (defaults to build/full/jniLibs arm64-v8a).
set -euo pipefail
umask 077
root=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-"$root/build/full/jniLibs"}
if (($#)); then shift; fi
if ((!$#)); then set -- arm64-v8a; fi
mkdir -p "$out"
out=$(cd "$out" && pwd)
export ANDROID_NDK_ROOT=${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:?set ANDROID_NDK_HOME}}
ANDROID_NDK_ROOT=$(cd "$ANDROID_NDK_ROOT" && pwd)
bins=("$ANDROID_NDK_ROOT"/toolchains/llvm/prebuilt/*/bin)
bin=${bins[0]}
test -x "$bin/clang"
export PATH="$bin:$PATH"
jobs=${JOBS:-4}
build=$(mktemp -d)
trap 'rm -rf -- "$build"' EXIT
cache=${SOURCE_CACHE:-"$build"}
mkdir -p "$cache"
cache=$(cd "$cache" && pwd)

# fetch verifies even cached source tarballs before extracting them.
fetch() {
  local dst="$cache/${1##*/}" hash
  if [[ ! -f $dst ]]; then
    curl --retry 3 --proto '=https' --proto-redir '=https' -fsSL "https://github.com/$1" -o "$build/fetching"
    mv "$build/fetching" "$dst"
  fi
  if command -v sha256sum >/dev/null; then hash=$(sha256sum "$dst"); else hash=$(shasum -a 256 "$dst"); fi
  [[ ${hash%% *} == "$2" ]] || { echo "Digest mismatch for ${dst##*/}" >&2; exit 1; }
}
fetch madler/zlib/releases/download/v1.3.1/zlib-1.3.1.tar.gz 9a93b2b7dfdac77ceba5a558a580e74667dd6fede4585b91eefb60f03b72df23
fetch openssl/openssl/releases/download/openssl-3.5.10/openssl-3.5.10.tar.gz 809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03
fetch aria2/aria2/releases/download/release-1.37.0/aria2-1.37.0.tar.xz 60a420ad7085eb616cb6e2bdf0a7206d68ff3d37fb5a956dc44242eb2f79b66b

for abi in "$@"; do
  case $abi in
    arm64-v8a) triple=aarch64-linux-android; ssl=android-arm64; machine=AArch64 ;;
    x86_64) triple=x86_64-linux-android; ssl=android-x86_64; machine='X86-64' ;;
    *) echo "Unsupported ABI $abi" >&2; exit 2 ;;
  esac
  prefix=$build/$abi/target
  mkdir -p "$prefix"
  cd "$build/$abi"
  for src in zlib-1.3.1.tar.gz openssl-3.5.10.tar.gz aria2-1.37.0.tar.xz; do tar xf "$cache/$src"; done
  (
    cd zlib-1.3.1
    CC=${triple}26-clang AR=llvm-ar RANLIB=llvm-ranlib CFLAGS='-Os -fPIC' ./configure --prefix="$prefix" --static
    make -j"$jobs" install
  )
  (
    cd openssl-3.5.10
    unset CC CXX LD AR RANLIB CFLAGS CXXFLAGS CPPFLAGS LDFLAGS
    ./Configure "$ssl" -D__ANDROID_API__=26 --prefix="$prefix" --libdir=lib -Os -fPIC \
      no-shared no-module no-apps no-docs no-tests no-ui-console
    make -j"$jobs" build_sw
    make install_sw
  )
  (
    cd aria2-1.37.0
    export CC=${triple}26-clang CXX=${triple}26-clang++ AR=llvm-ar RANLIB=llvm-ranlib STRIP=llvm-strip
    export CFLAGS='-Os -fPIE' CXXFLAGS='-Os -fPIE' CPPFLAGS="-I$prefix/include"
    export PKG_CONFIG_LIBDIR="$prefix/lib/pkgconfig" PKG_CONFIG_PATH=''
    export OPENSSL_CFLAGS="$CPPFLAGS" OPENSSL_LIBS="-L$prefix/lib -lssl -lcrypto -ldl"
    export ZLIB_CFLAGS="$CPPFLAGS" ZLIB_LIBS="-L$prefix/lib -lz"
    pageflags='-Wl,-z,max-page-size=16384 -Wl,-z,common-page-size=16384'
    export LDFLAGS="-L$prefix/lib $pageflags -pie -static-libstdc++"
    ./configure --build="$(./config.guess)" --host="$triple" --prefix="$prefix" \
      --enable-bittorrent --disable-metalink --disable-nls --disable-rpath --with-libz --with-openssl \
      --without-libcares --without-libssh2 --without-gnutls --without-libnettle --without-libgcrypt \
      --without-sqlite3 --without-libexpat --without-libxml2 --without-libuv --without-libgmp
    for dir in lib deps; do make -C "$dir" -j"$jobs"; done
    make -C src -j"$jobs" aria2c LDFLAGS="-L$prefix/lib $pageflags -Wc,-pie -Wc,-static-libstdc++ -Wc,-fPIE"
    exe=src/aria2c
    if [[ -f src/.libs/aria2c ]]; then exe=src/.libs/aria2c; fi
    llvm-strip -o "$prefix/libaria2c.so" "$exe"
  )
  elf=$prefix/libaria2c.so
  llvm-readelf -h -lW -d "$elf" > "$prefix/report"
  grep -Eq 'Type:[[:space:]]+DYN' "$prefix/report"
  grep -Ei "Machine:.*$machine" "$prefix/report"
  grep -q 'INTERP' "$prefix/report"
  if grep NEEDED "$prefix/report" | grep -Ev '\[lib(c|dl|log|m)\.so\]'; then exit 1; fi
  count=0
  while read -r align; do
    ((align >= 16384)) || exit 1
    count=$((count+1))
  done < <(awk '$1=="LOAD" {print $NF}' "$prefix/report")
  ((count > 0))
  mkdir -p "$out/$abi"
  install -m 755 "$elf" "$out/$abi/libaria2c.so"
  echo "$abi verified PIE, system libraries only, $count aligned LOAD segments"
done
