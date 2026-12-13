#!/usr/bin/env bash
# Whether the change under test touches anything but documentation. Writes
# `code=true` or `code=false` to $GITHUB_OUTPUT; the E2E job runs only when
# it is true (.github/workflows/ci.yml).
#
#   BASE  the commit to compare with: a pull request's base, or the commit
#         main pointed to before a push
#   HEAD  the commit under test
#
# Documentation is every `*.md` file and everything under `docs/`. Anything
# that cannot be determined counts as code, so a doubt runs the tests: no
# BASE (a branch's first push), a BASE that is not in the clone, a failed
# diff, an empty diff.
set -uo pipefail

code=true
if [ -n "${BASE:-}" ] && ! [[ "$BASE" =~ ^0+$ ]] \
    && git cat-file -e "${BASE}^{commit}" 2>/dev/null \
    && files="$(git diff --name-only "$BASE" "${HEAD:?}")" \
    && [ -n "$files" ]; then
  echo "changed files:"
  printf '%s\n' "$files" | sed 's/^/  /'
  # grep -v finds a line that is NOT documentation; none means docs only.
  if ! grep -qvE '(\.md$|^docs/)' <<<"$files"; then
    code=false
  fi
else
  echo "the changed files could not be determined: treating the change as code"
fi

echo "code=$code"
echo "code=$code" >> "${GITHUB_OUTPUT:-/dev/null}"
