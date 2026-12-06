#!/bin/bash
set -euo pipefail

# ya make compiles the Go standard library from contrib/go, but stamps binaries with the version
# of its pinned toolchain. This toolchain matches the standard library version instead.
usage="usage: setup_go_toolchain.sh <repository-root> <install-dir>"
root=${1:?$usage}
install_dir=${2:?$usage}

gostd_version=$(sed -n 's/^GOSTD_VERSION=//p' "$root/build/conf/go.conf")
go_version=$(head -n 1 "$root/contrib/go/_std_${gostd_version}/VERSION")
archive=$go_version.linux-amd64.tar.gz
goroot=$install_dir/$go_version

mkdir -p "$goroot"
curl -fsSL --retry 5 -o "$install_dir/$archive" "https://dl.google.com/go/$archive"
sha256=$(curl -fsSL --retry 5 "https://dl.google.com/go/$archive.sha256")
echo "$sha256  $install_dir/$archive" | sha256sum --check --quiet
tar -xzf "$install_dir/$archive" -C "$goroot" --strip-components=1
rm "$install_dir/$archive"

# ya make runs pack and covdata, which the Go distribution does not ship.
export GOCACHE="${GOCACHE:-$install_dir/go-build}"
for tool in pack covdata; do
    GOROOT=$goroot GOTOOLCHAIN=local "$goroot/bin/go" build -o "$goroot/pkg/tool/linux_amd64/$tool" "cmd/$tool"
done

echo "$goroot"
