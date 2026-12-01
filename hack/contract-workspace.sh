#!/usr/bin/env bash
#
# Copyright 2026 dagweave.
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU Affero General Public License, version 3, as
# published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
# General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.
#
# Resolves the dagweave checkout that test/contract builds against and pins it in
# a generated go.work, so the module cannot pick up whatever happens to sit at a
# relative path. Reports the tree on stderr and prints its absolute path on
# stdout for the caller to hand to the test. Exits non-zero when there is no
# dagweave to test against: a contract run that cannot name its dagweave says
# nothing about the code under test, so it must not look like a pass.

set -euo pipefail

usage="usage: $0 <dagweave-dir> <contract-dir> <dagweave-dir-origin>"
dir=${1:?$usage}
contract=${2:?$usage}
origin=${3:?$usage}

fail() {
	echo "contract: $1" >&2
	exit 1
}

# "file" is make's word for the Makefile's own default, i.e. nobody named a tree.
if [ "$origin" = file ] && [ "$(git rev-parse --git-common-dir 2>/dev/null || echo .git)" != .git ]; then
	fail "this is a linked worktree, so $dir is whichever checkout happens to sit beside it.
       Pass DAGWEAVE_DIR=<path to the dagweave checkout you mean>."
fi

[ -d "$dir" ] || fail "no dagweave checkout at $dir.
       Clone github.com/dagweave/dagweave beside this repo, or pass DAGWEAVE_DIR=<path>."

abs=$(cd "$dir" && pwd -P)
[ -f "$abs/go.mod" ] || fail "$abs has no go.mod, so it is not a dagweave checkout."

module=$(awk '$1 == "module" { print $2; exit }' "$abs/go.mod")
[ "$module" = github.com/dagweave/dagweave ] ||
	fail "$abs declares module $module, not github.com/dagweave/dagweave."

# dagweave writes catalog/bundle.json from its pin instead of committing it, and its api embeds the file.
if [ -x "$abs/scripts/catalog-bundle.sh" ]; then
	GOTOOLCHAIN=auto "$abs/scripts/catalog-bundle.sh" --if-stale >&2 || fail "could not write $abs/catalog/bundle.json, which dagweave's api embeds."
fi

revision=$(git -C "$abs" describe --tags --always --dirty 2>/dev/null || echo "no git checkout")
branch=$(git -C "$abs" rev-parse --abbrev-ref HEAD 2>/dev/null || echo "?")

# The workspace has to satisfy both modules, so it takes the higher go directive
# of the two. A directive taken from the contract module alone can sit below
# dagweave's, and go then refuses: "module ... requires go >= 1.27.0 (running go
# 1.26.5)". GOTOOLCHAIN=auto does not rescue that, because go decides whether to
# switch from the directives it can see up front, and this one only appears inside
# a replaced module.
contract_go=$(awk '$1 == "go" { print $2; exit }' "$contract/go.mod")
dagweave_go=$(awk '$1 == "go" { print $2; exit }' "$abs/go.mod")
work_go=$(printf '%s\n%s\n' "$contract_go" "$dagweave_go" | sort -V | tail -1)

cat >"$contract/go.work" <<EOF
go $work_go

use .

replace github.com/dagweave/dagweave => $abs
EOF

echo "contract: dagweave = $abs ($branch $revision)" >&2
echo "$abs"
