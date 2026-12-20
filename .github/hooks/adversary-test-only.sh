#!/usr/bin/env bash
# Denies the adversary agent edits outside _test.go files, so a reviewer can
# prove findings with tests but never change the code it reviews.
set -euo pipefail

payload=$(cat)
agent=$(jq -r '.agentType // ""' <<<"$payload")
if [[ "$agent" != "adversary" && "$agent" != *":adversary" ]]; then
	exit 0
fi

# toolArgs is an object or a JSON-encoded string, depending on the tool.
# apply_patch carries its file names inside the patch text.
paths=$(jq -r '
	(.toolArgs | if type == "string" then (. as $s | try fromjson catch {patch: $s}) else . end) as $a
	| [$a.path // empty]
	+ ([($a.patch // $a.input // "") | scan("(?m)^\\*\\*\\* (?:Add|Update|Delete) File: ([^\\n]+)")[0]])
	| .[]' <<<"$payload")

if [[ -z "$paths" ]]; then
	jq -n '{permissionDecision: "deny", permissionDecisionReason: "The adversary may only edit _test.go files; could not tell which file this edit touches"}'
	exit 0
fi
repo=$(realpath "$(dirname "$0")/../..")
while IFS= read -r path; do
	# Relative paths are taken from the repository root, the agents' cwd.
	resolved=$(cd "$repo" && realpath -m -- "$path")
	if [[ "$resolved" != "$repo"/* ]]; then
		jq -n --arg p "$path" '{permissionDecision: "deny", permissionDecisionReason: ("The adversary may only edit _test.go files in this repository, not " + $p)}'
		exit 0
	fi
	if [[ "$resolved" != *_test.go ]]; then
		jq -n --arg p "$path" '{permissionDecision: "deny", permissionDecisionReason: ("The adversary may only edit _test.go files, not " + $p)}'
		exit 0
	fi
done <<<"$paths"
