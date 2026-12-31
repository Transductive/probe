#!/usr/bin/env bash
# Compare the checked-out merge result to its base, or the entire push to its previous tip.
# Disabling rename detection keeps the deleted source visible for code renamed into docs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
docs=(
  ':(exclude,glob)**/*.md'
  ':(exclude,glob)docs/**/*.'{png,svg}
  ':(exclude,glob)site/**/*.'{css,html,js,png,jpg,svg,txt,woff2,scss}
)

mode=full
if [[ "$GITHUB_EVENT_NAME" == pull_request ||
      ("$GITHUB_EVENT_NAME" == push && "$GITHUB_REF" == refs/heads/main) ]] &&
   [[ "$BASE_SHA" =~ ^[0-9a-f]{40}$ ]] && git cat-file -e "$BASE_SHA^{commit}" 2>/dev/null; then
  diff=(git diff --quiet --no-renames --ignore-submodules=none "$BASE_SHA" HEAD --)
  if "${diff[@]}" . "${docs[@]}"; then
    if "${diff[@]}" .; then
      echo "Empty change set, running all checks"
    elif [[ $? == 1 ]]; then
      mode=docs
    fi
  fi
fi

echo "Validation scope: $mode"
echo "mode=$mode" >> "$GITHUB_OUTPUT"
