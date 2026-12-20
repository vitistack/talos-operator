---
name: change-workflow
description: The outline, review, TDD, and adversarial review loop for changing Go code in talos-operator. Use before changing reconciler, adapter, or other non-trivial Go logic, and before refactoring a function the lint baseline lists.
---

# Change workflow

A change goes through two reviews: one of the idea before any code exists,
and one of the code by a reviewer whose job is to find what is wrong with it.
Each catches mistakes the author can't see in their own work: names and
concepts in the outline, behaviour changes in the diff.

## When it applies

Run the full loop for any change to Go logic: reconcilers, adapters, new or
changed types, interfaces, or enums, and refactors.

Skip steps 1, 2, and 4 only for:

- renames the user asked for, by name;
- docs, comments, and ADRs;
- test-only changes;
- a fix of at most a few lines whose regression test states the whole
  behaviour.

When in doubt, run the loop. Never skip because the change "is simple"; say
which skip rule applies in the hand-back.

## 1. Outline

Before writing code, post an outline. Load `go-design` and the skill for the
code you touch first.

- **Concepts:** every new or changed type, function, method, and enum
  constant: its signature and a one-line doc comment. Name them from the
  Vocabulary in `docs/ARCHITECTURE.md`.
- **Shape:** for a phase or other larger function, its steps as
  observe, decide, and act.
- **Tests:** the new test cases, by name; the existing tests that cover the
  change.
- **Behaviour:** what changes on purpose. For a refactor, "none", plus every
  place you know the order of checks, calls, or errors could shift.
- **Open questions**, each with your recommended answer.

Check the outline against the go-design Review checklist before posting it.

## 2. Outline review

- **The user reviews** when the outline changes a public API, a CRD field, a
  package boundary, the architecture, a dependency, or behaviour. Ask with
  `ask_user` and wait.
- **Otherwise** hand the outline to the `outline-reviewer` agent, with the
  code it touches. Fix what it finds, or say why not, before writing code.

## 3. Implement test-first

Follow `reconciler-tdd`: one failing test per behaviour, seen red for the
right reason, then the least code to make it green. For a refactor, run the
existing tests before you start and after each step. Prove that tests written
after the code would fail, by briefly breaking the code they guard. Then
format, vet, lint, and test.

## 4. Adversarial review

Hand the change to the `adversary` agent:

- the base commit (or "uncommitted changes against HEAD");
- the outline, including the behaviour that changes on purpose;
- the files touched.

The adversary confirms each finding with a failing test, or labels it an
opinion. It may change only `_test.go` files, and the hook can't see what it
runs through `shell`, so check: run `hack/fingerprint-non-test.sh` before
handing over and again after. A different hash means it changed something
else; find out what, undo it, and report it in the hand-back.

Then for each finding:

- **Confirmed:** fix it, keep the test, and run step 3's checks again.
- **Refuted or opinion:** say so in the hand-back; don't argue it away
  silently.

After fixing confirmed findings, hand the fixes (not the whole change) to the
adversary again. Fixes bring their own bugs. Repeat until a pass confirms
nothing new.

## 5. Hand back

Report:

- what changed, by concept, not by file;
- intended behaviour changes;
- each review's findings and what happened to them;
- the checks run and their results;
- which skip rule applied, if any.
