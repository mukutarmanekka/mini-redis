# Contributing

Thanks for helping improve Mini Redis. The repository uses small, reviewable changes so that each part of the implementation has a clear purpose.

## Branch workflow

1. Start from an up-to-date `main` branch.
2. Create a focused branch using a prefix such as `feat/`, `fix/`, `test/`, or `docs/`.
3. Keep commits small and use descriptive Conventional Commit messages (for example, `feat: add key lookup`).
4. Run formatting, linting, and tests locally.
5. Open a pull request against `main`, explain the change, and include validation results.
6. Address review feedback and merge only after the checks pass.

Do not push feature implementation directly to `main`.

## Required local checks

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

## Scope

Prefer the smallest implementation that solves the current milestone. Avoid adding dependencies or compatibility features without a concrete need. Public behavior should be covered by tests and documented in the README when appropriate.
