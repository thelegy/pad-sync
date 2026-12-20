# Quality gates

Pull requests into `main` must be up to date and pass both GitHub Actions
jobs. The jobs also run after a squash merge to `main`.

- **Tests** runs the full test suite.
- **Clippy** uses reviewdog to annotate and fail on warnings on added or
  modified lines. Findings on unchanged lines do not block unrelated work.
  Compilation failures always fail the job.

Run the suite and see all lint findings locally with:

```sh
nix develop -c cargo test --locked --all-targets --all-features
nix develop -c cargo clippy --locked --all-targets --all-features -- --cap-lints warn
```

Keep the job names `Tests` and `Clippy` in sync with GitHub branch protection.
