---
name: adr
description: When and how to record a minimal Architecture Decision Record in docs/adrs/ for talos-operator. Use when a design question is settled (by the user, a grill session, research, or a rig experiment) that changes the architecture, a package boundary, an API or CRD field, the upgrade flow, error handling, or rules out an alternative; and when a later change reverses an earlier decision.
---

# ADRs for pivotal decisions

ADRs say why the code looks the way it does, so nobody re-argues a settled
question or undoes it by accident. Keep them minimal: a reader gets the point
in thirty seconds.

## When to write one

Write an ADR when a decision is settled and at least one is true:

- It is hard to reverse: a CRD field, a package boundary, a public interface,
  the upgrade or rollout flow, what is stored where.
- A reasonable colleague would pick another option without the context
  (e.g. "why not leader-last?", "why not the legacy upgrade API?").
- It rules out an alternative that was seriously considered or researched.
- It is backed by evidence that is expensive to repeat (rig measurement,
  upstream source reading, production numbers).

Don't write one for naming, refactors, bug fixes, library-version bumps, or
anything the code or a skill already makes obvious. Open questions stay in the
plan or the relevant doc, not in an ADR.

Settled means the user agreed. Write the ADR in the same change as the code it
explains. Never record a decision the user has not made.

## Format

File `docs/adrs/NNNN-short-kebab-title.md`, next free number, four digits.

```markdown
# NNNN: Decision as a short statement

Accepted, YYYY-MM.

**Context:** The forces and the problem, in 2-4 sentences. Link evidence
(`../talos-local.md`, `../cp-upgrade-strategies.md`, upstream issues).

**Decision:** What we do, in 2-4 sentences. Concrete names: types, fields,
RPCs, conditions.

**Consequences:** Costs and follow-ups, in 1-3 sentences: what this makes
harder and what must happen next (e.g. a change in vitistack/common).
```

Rules:

- No other sections, option lists, or diagrams. Comparisons go in a separate
  doc under `docs/` that the ADR links to.
- Under ~150 words. If it needs more, it is probably two decisions.
- Plain statements; no "we believe", no hedging.
- Status is `Accepted` or `Superseded by NNNN.` No `Proposed` files.
- Add a row to the table in `docs/adrs/README.md`.

## Changing a decision

Accepted ADRs are not rewritten. To change one:

1. Write a new ADR stating the new decision; link the old one in its Context.
2. Change the old ADR's status line to `Superseded by NNNN.` Nothing else.
3. Update the README table.

Fixing a typo, a broken link, or an ADR written earlier in the same
uncommitted change is fine.

## Keep the rest in step

The ADR records why; other files say what. When adding or superseding an ADR,
update whatever states the same decision: `docs/ARCHITECTURE.md`,
`docs/implementation-plan.md`, the matching skill under `.github/skills/`,
and `AGENTS.md`. A CRD decision also goes into the v1alpha3 proposal in
`vitistack/common`.

## Checklist

- [ ] The user has settled the decision.
- [ ] It meets a "when to write one" criterion.
- [ ] Context, Decision, Consequences only; under ~150 words.
- [ ] Evidence linked, not copied.
- [ ] README table updated; a superseded ADR is marked.
- [ ] ARCHITECTURE, skills, and AGENTS.md agree with it.
