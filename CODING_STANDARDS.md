# Coding standards

- The required `format` check runs gofmt from the Go version in `go.mod`. gofmt has no line-length setting, so Go code has no column limit. The required `lint` check runs golangci-lint at the exact version pinned in CI. Every dependency is pinned to an exact version.
- Deliver the issue's scope with the smallest change that meets it. Prefer deletion to new code.
- No caps, retries or fallbacks that no requirement names.
- Code explains itself. A comment stays only if it is one of these:
  - a legal or license header;
  - an explanation of behaviour forced by a vendor, platform or protocol we cannot change;
  - a formatter directive;
  - a doc comment that defines a public API contract;
  - an issue or RFC link for a constraint that code cannot express.
- If our own code would surprise a reader, reshape it (rename, extract, add a type) instead of explaining it. Encode a "must not change" constraint as a type, test or lint, then delete its comment. Suppress a lint or type error only when its rule is wrong, pedantic or style-only; otherwise fix the cause. Source: pstack's `comment-sicko` agent and `no-comments` skill (Lauren Tan).
