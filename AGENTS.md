# AGENTS.md

## Must read

- [`README.md`](README.md): what this is and its checks.
- [Comment convention](docs/comment_convention.md)
- [Code convention](docs/code_convention.md)

## Hosts

Hamlet, Orygami and z_engine take this repository as a submodule. A
change to the protocol or to pi's behaviour reaches all three: keep the
protocol version check strict, and say in the pull request what a host
must change.

## Branches and pull requests

- Prefix every branch with the name of the person it is for, as in
  `nixon/warm-turns`.
- The description says only what changed: no section for what was left
  out or comes next, and none listing checks or tests.

## Checks

Everything in the README's checks must be clean before a commit. Never
run live-provider tests unless the owner explicitly asks.
