#!/usr/bin/env bash
# Tests hack/cla-decide.sh: a ticked box passes, an unticked, missing or hidden one stays pending,
# and owners, members, collaborators and bots pass without one.
set -u
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

box='I agree to CLA.md for this contribution and every later one, and it is my own work or I have the right to submit it.'
fail=0
n=0

# expect NAME WANT ASSOCIATION LOGIN BODY [HEAD_REPO]  (HEAD_REPO defaults to a fork)
expect() {
  local name=$1 want=$2 assoc=$3 login=$4 body=$5 head=${6:-alice/connector} got
  n=$((n + 1))
  jq -n --arg a "$assoc" --arg l "$login" --arg b "$body" --arg h "$head" \
    '{author_association: $a, user: {login: $l}, body: $b, head: {repo: {full_name: $h}}, base: {repo: {full_name: "dagweave/connector"}}}' > "$tmp/pr.json"
  got=$("$here/cla-decide.sh" "$tmp/pr.json" | jq -r .state)
  [ "$got" = "$want" ] || { echo "cla-decide-test: $name: want $want, got $got"; fail=1; }
}

nl=$'\n'
expect "ticked" success CONTRIBUTOR alice "Fixes a bug.$nl$nl## Contributor licence agreement$nl$nl- [x] $box"
expect "ticked, capital X" success FIRST_TIME_CONTRIBUTOR alice "- [X] $box"
expect "ticked with a star bullet and different case" success CONTRIBUTOR alice "* [x] i agree to cla.md for this contribution and every later one"
expect "unticked" pending CONTRIBUTOR alice "- [ ] $box"
expect "box missing" pending CONTRIBUTOR alice "Fixes a bug."
expect "empty body" pending NONE alice ""
expect "a different box ticked" pending CONTRIBUTOR alice "- [x] I have added tests"
expect "ticked line that is not a list item" pending CONTRIBUTOR alice "[x] $box"
expect "ticked inside a comment" pending CONTRIBUTOR alice "<!-- - [x] $box -->$nl- [ ] $box"
expect "ticked inside a multi-line comment" pending CONTRIBUTOR alice "<!--$nl- [x] $box$nl-->"
expect "ticked inside an unclosed comment" pending CONTRIBUTOR alice "<!-- note$nl- [x] $box"
expect "ticked after a closed comment" success CONTRIBUTOR alice "<!-- note -->$nl- [x] $box"
expect "ticked inside a code fence" pending CONTRIBUTOR alice "\`\`\`$nl- [x] $box$nl\`\`\`"
expect "ticked inside a tilde fence" pending CONTRIBUTOR alice "~~~$nl- [x] $box$nl~~~"
expect "ticked after a code fence" success CONTRIBUTOR alice "\`\`\`$nl- [ ] $box$nl\`\`\`$nl- [x] $box"
expect "ticked in an indented code block" pending CONTRIBUTOR alice "    - [x] $box"
expect "owner, no box" success OWNER tico24 ""
expect "member, no box" success MEMBER bob ""
expect "collaborator, no box" success COLLABORATOR carol ""
expect "bot, no box" success NONE "renovate[bot]" ""
expect "branch in this repository, private owner" success CONTRIBUTOR tico24 "" dagweave/connector
expect "fork named like this repository by another owner" pending CONTRIBUTOR alice "" alice/connector
expect "null body from a bot" success NONE "dependabot[bot]" "null"

[ "$fail" = 0 ] && echo "cla-decide-test: $n passed"
exit "$fail"
