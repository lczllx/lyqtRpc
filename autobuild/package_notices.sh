#!/usr/bin/env bash
# 从实际构建环境收集声明。ZIP 带单测，Docker 镜像不带。
set -eu
dest=${1:?usage: package_notices.sh DEST zip|docker}
docs=${DOC_ROOT:-/usr/share}
mkdir -p "$dest/licenses"
cp LICENSE THIRD_PARTY_NOTICES.md "$dest/"
cp rpc/muduo/LICENSE "$dest/licenses/dlmuduo.txt"
packages=(libprotobuf-dev libjsoncpp-dev libcurl4-openssl-dev)
case "$2" in
  zip) packages+=(libgtest-dev) ;;
  docker) packages+=(libflatbuffers-dev) ;;
  *) exit 2 ;;
esac
if [[ "$2" == zip && -f "$docs/doc/libflatbuffers-dev/copyright" ]]; then
  packages+=(libflatbuffers-dev)
fi
for pkg in "${packages[@]}"; do
  cp "$docs/doc/$pkg/copyright" "$dest/licenses/$pkg.txt"
  if [[ "$pkg" == libflatbuffers-dev ]]; then
    cp "$docs/common-licenses/Apache-2.0" "$dest/licenses/"
  fi
done
