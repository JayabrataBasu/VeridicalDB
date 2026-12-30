#!/usr/bin/env bash
# Builds the release packages for every platform into build/release.
# Usage: scripts/release.sh [version]
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
VERSION=${1:-$(git describe --tags --always --dirty)}
OUT=build/release
PKG=github.com/JayabrataBasu/VeridicalDB/internal/build
LDFLAGS="-s -w -X $PKG.Version=$VERSION -X $PKG.Commit=$(git rev-parse --short HEAD) -X $PKG.Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"

rm -rf "$OUT"
mkdir -p "$OUT"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64; do
  os=${target%/*} arch=${target#*/}
  name=veridicaldb-$VERSION-$os-$arch
  suffix=
  [ "$os" = windows ] && suffix=.exe
  echo "Building $name"
  mkdir "$work/$name"
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -ldflags "$LDFLAGS" -o "$work/$name/veridicaldb$suffix" ./cmd/veridicaldb
  cp LICENSE USAGE.md OPERATIONS.md CHANGELOG.md config.example.yaml "$work/$name/"
  [ "$os" = linux ] && cp scripts/veridicaldb.service "$work/$name/"
  if [ "$os" = windows ]; then
    (cd "$work" && zip -qr - "$name") > "$OUT/$name.zip"
  else
    tar -C "$work" -czf "$OUT/$name.tar.gz" "$name"
  fi
done

cd "$OUT"
sha256sum veridicaldb-* > SHA256SUMS
cat SHA256SUMS
