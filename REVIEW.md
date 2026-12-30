# Review

Unfret reads this file and `CODING_STANDARDS.md` at the pull request's base commit. Record here the repository contracts and operator policy a reviewer cannot see in a diff. A finding blocks merge until a change fixes it, a code fact disproves it, or the repository owner waives it on the exact head. A preference or a hardening that changes no outcome is not a defect.

- T3 reports each provider's `UsageLimits` as an atomic snapshot under a single `CheckedAt` (never per-window partial refreshes), so a newer `CheckedAt` with an exhausted governing window confirms exhaustion even when sibling or rolling windows drift.
