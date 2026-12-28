#!/usr/bin/env bash
set -euo pipefail

KUBECTL=v1.37.0
KIND=v0.33.0
HELM=v4.3.3

bin=${1:-.tools/bin}
mkdir -p "$bin"
bin=$(cd "$bin" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

case "$(uname -s)" in
  Linux) os=linux; exe= ;;
  Darwin) os=darwin; exe= ;;
  MINGW* | MSYS* | CYGWIN*) os=windows; exe=.exe ;;
  *) echo "unsupported system: $(uname -s)"; exit 1 ;;
esac
case "$(uname -m)" in
  x86_64 | amd64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *) echo "unsupported processor: $(uname -m)"; exit 1 ;;
esac

sha256() {
  if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1 | tr -d '\\'
}

fetch() {
  echo "downloading $1"
  curl -fsSL --retry 3 -o "$work/$3" "$1"
  want=$(curl -fsSL --retry 3 "$2" | cut -d' ' -f1)
  [ "$(sha256 "$work/$3")" = "$want" ] || { echo "wrong checksum for $1"; exit 1; }
}

install() {
  chmod +x "$1"
  mv -f "$1" "$bin/$2$exe"
}

has() {
  [ -x "$bin/$1$exe" ] && "$bin/$1$exe" "${@:3}" 2>/dev/null | grep -qF "$2"
}

if ! has kubectl "$KUBECTL" version --client; then
  url=https://dl.k8s.io/release/$KUBECTL/bin/$os/$arch/kubectl$exe
  fetch "$url" "$url.sha256" kubectl
  install "$work/kubectl" kubectl
fi
if ! has kind "$KIND" version; then
  url=https://kind.sigs.k8s.io/dl/$KIND/kind-$os-$arch
  fetch "$url" "$url.sha256sum" kind
  install "$work/kind" kind
fi
if ! has helm "$HELM" version --short; then
  url=https://get.helm.sh/helm-$HELM-$os-$arch.tar.gz
  fetch "$url" "$url.sha256sum" helm.tar.gz
  tar -xzf "$work/helm.tar.gz" -C "$work"
  install "$work/$os-$arch/helm$exe" helm
fi
echo "kubectl $KUBECTL, kind $KIND and helm $HELM are in $bin"

missing=0
for tool in docker uv; do
  command -v "$tool" >/dev/null || { echo "still missing: $tool"; missing=1; }
done
exit $missing
