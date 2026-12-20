# Code convention

Adapted from Hamlet's, which this repository's code came from.

## The Rust API Guidelines are the base

This convention builds on the
[Rust API Guidelines checklist](https://rust-lang.github.io/api-guidelines/checklist.html)
and says nothing where the two agree. The documentation items (C-CRATE-DOC,
C-EXAMPLE, C-LINK, C-HIDDEN, C-FAILURE) are required in
`agent_runtime_protocol`, whose doc comments become its schema; the
publication items (C-METADATA, C-RELNOTES, C-STABLE, C-SEALED) do not
apply, as no crate is published. Comments follow
[the comment convention](comment_convention.md).

## A name says what a thing is

- A boolean method reads as a question: `is_`, `has_`, `can_`.
- A type's name does not repeat its module's or its parent's.
- An id is a newtype, not a `String` alias.
- A `bool` or `Option` argument that changes what a function does becomes an
  enum.
- No abbreviations.

## A defect is an `anyhow` error, an expected outcome a typed rejection

A defect, which should never happen, is an `anyhow::Result`; an expected
outcome is a typed rejection the caller can match on. An error type derives
`Error` with `thiserror`; no `Result<_, String>`.

## Ownership and borrowing come first

Plain ownership and borrowing are the default. `Arc`, `Rc`,
`Box<dyn Trait>`, `Mutex`, `RwLock`, `Cell` and `RefCell` are used where
the code needs shared ownership or interior mutability; where that need is
not obvious, a comment at the code says why.

## Turbofish, not an annotated binding

Pin a generic call's type on the call (`.collect::<Vec<_>>()`), not on the
binding.

## A rule a lint can check is a lint

Every such rule is set in the workspace lint block in `Cargo.toml` and in
`clippy.toml`, and a lint is silenced with `#[expect(lint, reason = "...")]`
at the narrowest scope. `unsafe_code` is denied.

## Test our own code, and only what can break

A test covers logic written here where a mistake is hard to see in review, or
what the hosts depend on: wire contracts, lifecycle, recovery. Do not assert
that a `clamp` clamps, restate a line as a table of asserts, or test a
constant or wording. When it is a toss-up, leave it out.

## A test sits beside what it tests

Unit tests are inline in their module, and move to `tests.rs` in the
module's folder past roughly 300 lines. `tests/` holds only tests through the
public API.

## Other rules

- No `mod.rs`: use the filename.
- When code moves, every `use` that names it changes to its new home; no
  `pub use` keeps the old path alive.
