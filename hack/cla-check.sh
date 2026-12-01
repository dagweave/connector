#!/bin/sh
# Passes when the pull request author's GitHub login is in the signers file.
# Usage: cla-check.sh LOGIN [FILE]
set -eu
login=$1
signers=${2:-.github/cla-signers.txt}
if grep -v '^#' "$signers" | grep -qixF -- "$login"; then
  echo "cla-check: $login has signed CLA.md."
  exit 0
fi
echo "cla-check: $login has not signed CLA.md. Read it, then add your GitHub login on a line of its own to $signers in this pull request." >&2
exit 1
