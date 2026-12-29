#!/usr/bin/env bash
set -euo pipefail

version=${1:?Pass a Go module version}
branch_ref=${2:?Pass the release branch ref}
export GOWORK=off

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

[[ "$version" =~ ^v[01]\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] ||
  fail 'Use a stable v0 or v1 Go module version such as v0.1.0.'

git fetch --tags origin "$branch_ref"
branch_tip=$(git rev-parse FETCH_HEAD)
root_tag="refs/tags/$version"
release_commit=
if git show-ref --verify --quiet "$root_tag"; then
  release_commit=$(git rev-parse "$root_tag^{commit}")
  git merge-base --is-ancestor "$release_commit" "$branch_tip" ||
    fail "$version is outside the release branch history."
  git checkout --detach "$release_commit"
else
  [[ "$(git rev-parse HEAD)" == "$branch_tip" ]] ||
    fail 'The branch advanced since dispatch. Start a new run from the default branch.'
fi

root_module=$(go mod edit -json | jq -er .Module.Path)
module_dirs=(.)
tags=("$version")
public_modules=("$root_module")
changed_dirs=()

while IFS= read -r -d '' manifest; do
  dir=${manifest%/go.mod}
  metadata=$(go mod edit -json "$manifest")
  module=$(jq -er .Module.Path <<< "$metadata")
  [[ "$module" == "$root_module/$dir" ]] || continue
  module_dirs+=("$dir")
  case "/$dir/" in
    */internal/*) ;;
    *)
      tags+=("$dir/$version")
      public_modules+=("$module")
      ;;
  esac

done < <(git ls-files -z -- '*/go.mod')

# Discover the complete set first: internal/integration sorts before the
# adapters it imports. Only public modules get a release version.
for dir in "${module_dirs[@]}"; do
  manifest="$dir/go.mod"
  metadata=$(go mod edit -json "$manifest")
  changed=false
  for dependency in "${public_modules[@]}"; do
    requirement=$(jq -r --arg dependency "$dependency" '.Require[]? | select(.Path == $dependency) | .Version' <<< "$metadata")
    if [[ -n "$requirement" && "$requirement" != "$version" ]]; then
      # Older releases used local v0.0.0 placeholders in the integration suite.
      if [[ -n "$release_commit" && "$dir" == internal/integration && "$requirement" == v0.0.0 ]]; then
        continue
      fi
      [[ -z "$release_commit" ]] || fail "$manifest requires $dependency@$requirement instead of $version."
      go mod edit -require="$dependency@$version" "$manifest"
      changed=true
    fi
  done
  if [[ "$changed" == true ]]; then
    changed_dirs+=("$dir")
  fi
done

for dir in ${changed_dirs[@]+"${changed_dirs[@]}"}; do
  go -C "$dir" mod tidy
done

for tag in "${tags[@]}"; do
  ref="refs/tags/$tag"
  if [[ -n "$release_commit" ]]; then
    git show-ref --verify --quiet "$ref" || fail "Missing release tag $tag."
    [[ "$(git rev-parse "$ref^{commit}")" == "$release_commit" ]] ||
      fail "Tag $tag points to a different commit."
  elif git show-ref --verify --quiet "$ref"; then
    fail "Tag $tag already exists."
  fi
done

# A rerun can finish the GitHub Release after all Git refs were pushed.
if [[ -n "$release_commit" ]]; then
  exit 0
fi

for dir in "${module_dirs[@]}"; do
  go -C "$dir" test -mod=readonly ./...
done

git config user.name 'github-actions[bot]'
git config user.email '41898282+github-actions[bot]@users.noreply.github.com'
git add -A -- go.mod go.sum '*/go.mod' '*/go.sum'
git commit --allow-empty -m "Release $version"

refspecs=("HEAD:$branch_ref")
for tag in "${tags[@]}"; do
  git tag -a "$tag" -m "$tag"
  refspecs+=("refs/tags/$tag:refs/tags/$tag")
done

git push --atomic origin "${refspecs[@]}"
