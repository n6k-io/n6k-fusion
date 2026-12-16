#!/usr/bin/env bash
# Tags origin/main HEAD (or USE_REF, any commit on origin/main) with v<pyproject version>.
# Does not push. Set DRY_RUN=1 to print the plan only.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

die() {
	echo "error: $*" >&2
	exit 1
}

gh auth status > /dev/null 2>&1 || die "gh is not authenticated (run: gh auth login)"

git fetch --quiet origin main --tags
if [[ -n "${USE_REF:-}" ]]; then
	sha="$(git rev-parse --verify "$USE_REF^{commit}")" || die "USE_REF '$USE_REF' is not a commit"
	git merge-base --is-ancestor "$sha" origin/main || die "$sha is not on origin/main"
else
	[[ "$(git rev-parse --abbrev-ref HEAD)" == "main" ]] || die "not on main"
	[[ -z "$(git status --porcelain)" ]] || die "working tree is not clean"
	sha="$(git rev-parse HEAD)"
	[[ "$sha" == "$(git rev-parse origin/main)" ]] || die "HEAD ($sha) is not origin/main"
fi

run="$(gh api "repos/{owner}/{repo}/actions/workflows/ci.yml/runs?head_sha=$sha&event=push&branch=main" \
	--jq '.workflow_runs[0] | "\(.status) \(.conclusion) \(.html_url)"')"
[[ -n "$run" ]] || die "no ci.yml push run for $sha"
read -r status conclusion url <<< "$run"
[[ "$status" == "completed" && "$conclusion" == "success" ]] \
	|| die "ci.yml for $sha is $status/$conclusion: $url"

read -r name version <<< "$(git show "$sha:pyproject.toml" \
	| python3 -c 'import sys, tomllib; p = tomllib.load(sys.stdin.buffer)["project"]; print(p["name"], p["version"])')"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "pyproject version '$version' is not x.y.z"

pypi="$(curl -s -o /dev/null -w '%{http_code}' "https://pypi.org/pypi/$name/$version/json")"
[[ "$pypi" == "404" ]] || die "$name==$version is already on PyPI (HTTP $pypi) - bump the version"

tag="v$version"
local_sha="$(git rev-parse -q --verify "refs/tags/$tag^{commit}" || true)"
remote_sha="$(git ls-remote origin "refs/tags/$tag^{}" "refs/tags/$tag" | awk 'END { print $1 }')"
if [[ -n "$local_sha" && -n "$remote_sha" && "$local_sha" != "$remote_sha" ]]; then
	die "$tag differs locally ($local_sha) and on origin ($remote_sha)"
fi
existing="${remote_sha:-$local_sha}"
if [[ "$existing" == "$sha" ]]; then
	echo "$tag already on $sha"
	exit 0
fi
[[ -z "$existing" ]] || die "$tag already exists on $existing"

echo "will tag $sha: $tag"
if [[ "${DRY_RUN:-0}" == "1" ]]; then
	exit 0
fi

git tag -a "$tag" -m "$tag" "$sha"
echo "created: $tag"
echo "push with: git push origin $tag"
