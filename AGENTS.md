# Agent Instructions

## Tooling
- Much tooling is only available in the nix dev shell, e.g. use `nix develop -c cargo` to interface with cargo

## Before chaninging code
- Respect the docs/vision.md

## After chaninging code
- Update docs if behavior or structure changed
- You can *only* run the program by calling `./test-helper`

## Rules
- Prefer small, reviewable changes
- Keep docs concise
- Separate facts from assumptions
