#!/usr/bin/env bash
# Decides the cla commit status for a pull request.
# Usage: cla-decide.sh PR_JSON_FILE   (the body of GET /repos/OWNER/REPO/pulls/N)
# Prints {"state": "success" | "pending", "description": "..."}. It never fails on an unticked box.
#
# success: the author is an owner, member, collaborator or bot, the PR comes from a branch in this
# repository, or the description has the CLA box
# ticked. pending: anything else. A ticked box inside an HTML comment or a code block does not count.
# The description is untrusted: it is only read from the file here and never reaches a shell command.
set -eu
pr=$1

assoc=$(jq -r '.author_association // ""' "$pr")
login=$(jq -r '.user.login // ""' "$pr")

emit() { jq -n --arg s "$1" --arg d "$2" '{state: $s, description: $d}'; }

case "$assoc" in
  OWNER | MEMBER | COLLABORATOR) emit success "Opened by a maintainer or collaborator: no CLA tick needed"; exit 0 ;;
esac
case "$login" in
  *"[bot]") emit success "Opened by a bot: no CLA tick needed"; exit 0 ;;
esac
# A branch in this repository means write access. An owner whose org membership is private shows as CONTRIBUTOR.
if [ "$(jq -r '(.head.repo.full_name // "head") == (.base.repo.full_name // "base")' "$pr")" = true ]; then
  emit success "Opened from a branch in this repository: no CLA tick needed"; exit 0
fi

# Drop HTML comments (an unclosed one hides the rest), then fenced code blocks, then look for a ticked
# list item of at most three spaces' indent (more is an indented code block).
if jq -r '.body // ""' "$pr" \
  | jq -Rrs 'gsub("<!--[\\s\\S]*?-->"; "") | sub("<!--[\\s\\S]*$"; "")' \
  | awk '/^ {0,3}(```|~~~)/ { fence = !fence; next } !fence' \
  | grep -Eiq '^ {0,3}[-*+] +\[x\] +I agree to CLA\.md for this contribution and every later one'; then
  emit success "CLA accepted (CLA.md)"
else
  emit pending "Tick the CLA box in the pull request description"
fi
