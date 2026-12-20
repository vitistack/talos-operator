#!/usr/bin/env bash
# Prints one hash of the repository state outside _test.go files: HEAD, the
# stash, and every tracked and untracked non-test change. Run it before and
# after the adversary agent; a different hash means it touched more than tests.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
{
	git rev-parse HEAD
	git stash list
	git diff HEAD -- . ':!*_test.go'
	git ls-files --others --exclude-standard -z -- . ':!*_test.go' | xargs -0 -r sha256sum
} | sha256sum | cut -d' ' -f1
