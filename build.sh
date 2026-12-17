#!/bin/sh
set -eu
mkdir -p dist
version=$(git describe --tags --always --dirty 2>/dev/null || echo dev)
for arch in amd64 arm64
do
  CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath \
    -ldflags="-s -w -X main.version=$version" -o "dist/server-monitor-linux-$arch" .
done
(cd dist && sha256sum server-monitor-linux-amd64 server-monitor-linux-arm64 > checksums.txt)
