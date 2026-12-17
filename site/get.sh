#!/bin/sh
# Installs n6k-fusion from a GitHub release:
#   curl -fsSL https://n6k-io.github.io/n6k-fusion/get.sh | sh
#
# N6K_FUSION_VERSION  release tag to install (default: the latest release)
# N6K_FUSION_BIN_DIR  where it goes (default: ~/.local/bin)

set -eu

repo="n6k-io/n6k-fusion"
bin_dir="${N6K_FUSION_BIN_DIR:-$HOME/.local/bin}"

fail() {
	echo "get.sh: $*" >&2
	exit 1
}

for tool in curl tar uname awk; do
	command -v "$tool" >/dev/null 2>&1 || fail "$tool is required"
done

case "$(uname -s)" in
	Linux) os=linux ;;
	Darwin) os=darwin ;;
	*) fail "unsupported OS $(uname -s)" ;;
esac

case "$(uname -m)" in
	x86_64 | amd64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) fail "unsupported architecture $(uname -m)" ;;
esac

# A Rosetta shell reports x86_64 on Apple silicon.
if [ "$os" = darwin ] && [ "$arch" = amd64 ]; then
	[ "$(sysctl -n sysctl.proc_translated 2>/dev/null)" = 1 ] || fail "there is no release for Intel Macs"
	arch=arm64
fi

version="${N6K_FUSION_VERSION:-}"
if [ -z "$version" ]; then
	# The redirect names the tag without spending GitHub API rate limit.
	latest="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$repo/releases/latest")" ||
		fail "could not resolve the latest release"
	version="${latest##*/}"
	case "$version" in
		"" | latest | releases) fail "no release published yet" ;;
	esac
fi

name="n6k-fusion-$version-$os-$arch"
base="https://github.com/$repo/releases/download/$version"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

echo "Downloading $name"
curl -fsSL -o "$tmp/$name.tar.gz" "$base/$name.tar.gz" || fail "no $name.tar.gz in release $version"
curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS" || fail "no SHA256SUMS in release $version"

want="$(awk -v f="$name.tar.gz" '$2 == f { print $1 }' "$tmp/SHA256SUMS")"
[ -n "$want" ] || fail "$name.tar.gz is not listed in SHA256SUMS"
if command -v sha256sum >/dev/null 2>&1; then
	got="$(sha256sum "$tmp/$name.tar.gz" | awk '{ print $1 }')"
else
	got="$(shasum -a 256 "$tmp/$name.tar.gz" | awk '{ print $1 }')"
fi
[ "$got" = "$want" ] || fail "checksum mismatch for $name.tar.gz"

tar -xzf "$tmp/$name.tar.gz" -C "$tmp"
mkdir -p "$bin_dir"
# Moved, not written over: one that runs goes on.
cp "$tmp/$name/n6k-fusion" "$bin_dir/.n6k-fusion.new"
mv -f "$bin_dir/.n6k-fusion.new" "$bin_dir/n6k-fusion"

echo "Installed n6k-fusion $version to $bin_dir/n6k-fusion"

case ":$PATH:" in
	*":$bin_dir:"*) ;;
	*) echo "Add $bin_dir to your PATH: export PATH=\"$bin_dir:\$PATH\"" ;;
esac
