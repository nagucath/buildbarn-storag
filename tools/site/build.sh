#!/usr/bin/env bash
# Build the Linux site worker without changing the checkout or the SDK.
set -euo pipefail
root=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$root/../.." && pwd)
output=$(realpath -m "${1:?expected a destination binary}")
workdir=$(mktemp -d)
trap 'rm -r -- "$workdir"' EXIT
export GOWORK=off GOTOOLCHAIN=local GOFLAGS=-mod=readonly
cp -r "$repo"/{cmd,internal,pkg,go.mod,go.sum} "$workdir/"
cd "$workdir"
go test -race ./pkg/blobstore/site
# Upstream's Bazel test mocks do not exist in the Git archive. Check all
# production files in the modified packages, including build constraints.
go vet ./pkg/blobstore/site
for pkg in ./pkg/blobstore/buffer ./pkg/blobstore/local ./pkg/blobstore/configuration ./pkg/blobstore/grpcservers ./cmd/bb_storage; do
    mapfile -t files < <(go list -f '{{range .GoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}' "$pkg" | sed '/^$/d')
    go vet "${files[@]}"
done
CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags='-s -w' -o "$output" ./cmd/bb_storage
sha256sum "$output"
