#!/usr/bin/env bash
# Wraps the release binary of a target into a .deb, an .rpm and a pacman package in dist/. The binary
# is static, so one package per architecture runs on every distribution. Downloads nfpm unless it is
# installed.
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

nfpm=nfpm
if ! command -v nfpm > /dev/null; then
  nfpm_version=2.49.0
  nfpm_sha256=2afaa5ffb5e3493402e31e7c67a5a1fb42133e3f66fc315ca0051934125561c7
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' EXIT
  curl -fsSL -o "$tmp/nfpm.tar.gz" \
    "https://github.com/goreleaser/nfpm/releases/download/v$nfpm_version/nfpm_${nfpm_version}_Linux_x86_64.tar.gz"
  echo "$nfpm_sha256  $tmp/nfpm.tar.gz" | sha256sum --check --quiet
  tar -xzf "$tmp/nfpm.tar.gz" -C "$tmp" nfpm
  nfpm="$tmp/nfpm"
fi

export PACKAGE_ARCH="$arch"
export PACKAGE_BINARY="target/$target/release/uatu"
mkdir -p dist
# Each format sorts a prerelease before its release only when it is spelled its way:
# 1.2.3-beta.1 becomes 1.2.3~beta.1 for apt and dnf, and 1.2.3beta.1 for pacman.
for packager in deb rpm; do
  PACKAGE_VERSION="${version/-/\~}" "$nfpm" package --config packaging/nfpm.yaml --packager "$packager" --target dist/
done
PACKAGE_VERSION="${version/-/}" "$nfpm" package --config packaging/nfpm.yaml --packager archlinux --target dist/
