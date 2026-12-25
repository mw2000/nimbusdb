# Conventional Commits

Write every commit message in Conventional Commits format:

```
<type>: <imperative summary in lower case>
```

- Types: `feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `chore`, `build`, `ci`.
- Subject line in lower case, no trailing period, imperative mood (`fix`, not `fixed` or `fixes`).
- Omit the scope unless one crate clearly owns the change (`perf(core): ...`).
- Use the body to say what changed and why when the subject alone is not enough.
- Breaking changes: add `!` after the type and a `BREAKING CHANGE:` footer.
