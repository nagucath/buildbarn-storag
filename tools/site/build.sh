#!/usr/bin/env bash
# Build the Linux site worker without changing the checkout or the SDK.
set -euo pipefail
root=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$root/../.." && pwd)
output=$(realpath -m "${1:?expected a destination binary}")
infra=$(realpath "${2:?expected the Infra checkout}")
workdir=$(mktemp -d)
trap 'rm -r -- "$workdir"' EXIT
export GOWORK=off GOTOOLCHAIN=local GOFLAGS=-mod=readonly
cp -R "$repo"/{cmd,internal,pkg,go.mod,go.sum} "$workdir/"
cd "$workdir"
# Only import the checked Linux Go source closure. Keep the worker's
# dependency graph and the SDK's public import paths unchanged.
sdk=third_party/infra/go
mkdir -p "$sdk"
cp "$root/infra.go.mod" "$sdk/go.mod"
while read -r hash path; do
    [[ $hash =~ ^[a-f0-9]{64}$ && $path =~ ^(crypto/entropy|files|storage|time/timer)/[A-Za-z0-9_/]+\.go$ ]] || exit 1
    install -D -m 0644 "$infra/go/$path" "$sdk/$path"
done < "$root/infra.sha256"
(cd "$sdk" && sha256sum --strict --quiet --check "$root/infra.sha256")
go test -race -count=1 -v ./pkg/blobstore/site
# Upstream's Bazel test mocks do not exist in the Git archive. Check all
# production files in the modified packages, including build constraints.
go vet ./pkg/blobstore/site
for pkg in ./pkg/program ./pkg/blockdevice ./pkg/blobstore/buffer ./pkg/blobstore/local ./pkg/blobstore/configuration ./pkg/blobstore/grpcservers ./cmd/bb_storage; do
    mapfile -t files < <(go list -f '{{range .GoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}' "$pkg" | sed '/^$/d')
    case "$pkg" in
        ./pkg/blobstore/grpcservers) files+=("$PWD/$pkg/site_stream_test.go") ;;
        ./pkg/blockdevice) files+=("$PWD/$pkg/site_sparse_linux_test.go") ;;
        ./pkg/blobstore/local) files+=("$PWD/$pkg/site_refresh_test.go") ;;
    esac
    if [[ $pkg == ./pkg/blockdevice || $pkg == ./pkg/blobstore/local || $pkg == ./pkg/blobstore/grpcservers ]]; then
        go test -race -count=1 -v "${files[@]}"
    fi
    go vet "${files[@]}"
done
CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags='-s -w' -o "$output" ./cmd/bb_storage
CGO_ENABLED=0 go build -a -trimpath -buildvcs=false -ldflags='-s -w' -o "$workdir/bb-site-compare" ./cmd/bb_storage
cmp "$output" "$workdir/bb-site-compare"
sha256sum "$output"
