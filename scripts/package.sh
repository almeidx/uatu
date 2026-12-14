#!/usr/bin/env bash
# Wraps the release binary of a target into a .deb and an .rpm in dist/. The binary is static, so
# one package per architecture runs on every distribution. Also writes the licenses of the crates in
# the binary to target/THIRD-PARTY-LICENSES.txt, for the packages and the release archive.
# Downloads nfpm and cargo-about unless they are installed.
#
# Usage: package.sh <x86_64-unknown-linux-musl|aarch64-unknown-linux-musl>
set -euo pipefail
cd "$(dirname "$0")/.."

target="${1:?usage: package.sh <target>}"
case "$target" in
  x86_64-*) arch=amd64 ;;
  aarch64-*) arch=arm64 ;;
  *)
    echo "Unsupported target: $target" >&2
    exit 1
    ;;
esac
version="$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# download <url> <sha256>: fetches a release archive to $tmp/archive.tar.gz.
download() {
  curl -fsSL -o "$tmp/archive.tar.gz" "$1"
  echo "$2  $tmp/archive.tar.gz" | sha256sum --check --quiet
}

nfpm=nfpm
if ! command -v nfpm > /dev/null; then
  nfpm_version=2.49.0
  download "https://github.com/goreleaser/nfpm/releases/download/v$nfpm_version/nfpm_${nfpm_version}_Linux_x86_64.tar.gz" \
    2afaa5ffb5e3493402e31e7c67a5a1fb42133e3f66fc315ca0051934125561c7
  tar -xzf "$tmp/archive.tar.gz" -C "$tmp" nfpm
  nfpm="$tmp/nfpm"
fi

cargo_about=cargo-about
if ! command -v cargo-about > /dev/null; then
  cargo_about_release=cargo-about-0.9.3-x86_64-unknown-linux-musl
  download "https://github.com/EmbarkStudios/cargo-about/releases/download/0.9.3/$cargo_about_release.tar.gz" \
    3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4
  tar -xzf "$tmp/archive.tar.gz" -C "$tmp" --strip-components=1 "$cargo_about_release/cargo-about"
  cargo_about="$tmp/cargo-about"
fi

# The binary holds every crate it depends on, and their licenses ask for their text to come with it.
"$cargo_about" generate --locked --fail --config packaging/about.toml \
  --output-file target/THIRD-PARTY-LICENSES.txt packaging/third-party-licenses.hbs

export PACKAGE_ARCH="$arch"
export PACKAGE_BINARY="target/$target/release/uatu"
# apt and dnf sort a prerelease before its release only when it is spelled 1.2.3~beta.1.
export PACKAGE_VERSION="${version/-/\~}"
mkdir -p dist
for packager in deb rpm; do
  "$nfpm" package --config packaging/nfpm.yaml --packager "$packager" --target dist/
done
