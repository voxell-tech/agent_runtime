# agent_runtime

The agent runtime that Hamlet, Orygami and z_engine share: pi, the
program that runs an agent's conversations, and the protocol a host
program drives it with.

- [`pi/`](pi/): the pi harness, a Node program built on Earendil's
  `pi-ai` and `pi-durable`. It holds each conversation durably, calls
  the model, streams the answer, requests tools and recovers after a
  crash. It decides nothing itself: it requests the system prompt, the
  model and its credential, and every tool call from its host.
- [`crates/agent_runtime_protocol`](crates/agent_runtime_protocol/): the
  runtime protocol as Rust types, one JSON message per line on pi's
  standard input and output. pi validates messages against the schema
  generated from these types (`pi/src/protocol-schema.ts`).
- [`crates/agent_runtime_host`](crates/agent_runtime_host/): a host for
  pi. It starts pi, answers its requests through the `Host` trait (the
  system prompt, the model call and its credential, each tool call), and
  streams each turn as events. It starts pi again when it exits, and a
  running turn carries on in the next process.

Both came from Hamlet (`harnesses/pi` and `hamlet_protocol::runtime`)
with their history; Hamlet's `docs/harness.md` describes how its server
runs them. The protocol's doc comments call the host "the server".

## Using it

A project takes this repository as a git submodule and depends on the
crates by path. It ships pi's folder, with its installed packages, and
Node beside its own program, and gives their paths to
`agent_runtime_host::Config`:

```rust,ignore
let runtime = Runtime::start(config, my_host);
let chat = runtime.open("canvas-42", model).await?;
let mut turn = chat.submit("Draw a heart.").await?;
while let Some(event) = turn.next().await {
    // Event::Text, Thinking, Kept, Usage, then Done or Unanswered.
}
```

pi itself starts as:

```sh
node --disable-warning=ExperimentalWarning pi/src/main.ts \
  --runtime <id> --store <file> --transport stdio
```

## Checks

pi needs the Node in `pi/.nvmrc`; the host's tests start it, on its
faux model:

```sh
npm ci --prefix pi
cargo +nightly fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
(cd pi && npm run check && npm test)
```

When the protocol's types change, `cargo test` rewrites
`pi/src/protocol-schema.ts` and fails once: commit it.

## License

MIT or Apache-2.0, at your option.
