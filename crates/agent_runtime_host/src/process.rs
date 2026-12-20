//! One pi process: its start, its handshake and its lines.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use agent_runtime_protocol::{
    Hello, HelloRefusal, Rejected, RuntimeMessage, ServerMessage,
    ToolSpec, VERSION, Welcome,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::Config;

/// How long pi may take to say `hello`.
const HELLO_WAIT: Duration = Duration::from_secs(60);

/// Whether pi may make its store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Store {
    /// The first start: pi makes the store.
    Make,
    /// Every later start: a store that is gone is reported missing
    /// rather than made empty.
    Open,
}

/// The command that starts pi's entry `entry` (`src/main.ts` in pi's
/// folder) with Node `node`,
/// as the runtime `runtime` keeping its conversations in `store`, its
/// standard input and output piped and its standard error inherited.
/// `faux` is a script answering in place of every model.
pub fn command(
    node: &Path,
    entry: &Path,
    runtime: &str,
    store: (&Path, Store),
    faux: Option<&Path>,
) -> Command {
    let mut command = Command::new(node);
    command
        .arg("--disable-warning=ExperimentalWarning")
        .arg(entry)
        .arg("--runtime")
        .arg(runtime)
        .arg("--store")
        .arg(store.0)
        .args(["--transport", "stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if store.1 == Store::Make {
        command.arg("--fresh");
    }
    if let Some(faux) = faux {
        command.arg("--faux").arg(faux);
    }
    // CREATE_NO_WINDOW: a program with no console of its own, such as
    // a windowed app or a background server, would otherwise open one
    // for pi.
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);
    command
}

/// A pi process that was welcomed.
pub(crate) struct Pi {
    // Dropped with the process, which it kills.
    _child: Child,
    input: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
}

/// Why a pi did not start.
pub(crate) enum StartFailure {
    /// Starting it again cannot help, as with Node missing or another
    /// protocol version.
    Final(String),
    /// It exited or said nothing in time.
    Again(String),
}

impl Pi {
    /// Starts pi and welcomes it, offering `tools`.
    pub(crate) async fn start(
        config: &Config,
        tools: Vec<ToolSpec>,
        id: String,
    ) -> Result<Self, StartFailure> {
        let store = if config.store.exists() {
            Store::Open
        } else {
            Store::Make
        };
        let mut child = command(
            &config.node,
            &config.pi.join("src/main.ts"),
            &config.runtime,
            (&config.store, store),
            config.faux.as_deref(),
        )
        .spawn()
        .map_err(|error| {
            StartFailure::Final(format!(
                "Node could not be started from {}: {error}",
                config.node.display()
            ))
        })?;
        let (Some(input), Some(output)) =
            (child.stdin.take(), child.stdout.take())
        else {
            return Err(StartFailure::Final(
                "pi's standard input and output are not piped."
                    .to_owned(),
            ));
        };
        let mut pi = Self {
            _child: child,
            input,
            lines: BufReader::new(output).lines(),
        };
        let hello = tokio::time::timeout(HELLO_WAIT, pi.hello())
            .await
            .map_err(|_| {
                StartFailure::Again(
                    "pi did not say hello in time.".to_owned(),
                )
            })??;
        if let Some(refusal) = hello.refusal(&config.runtime) {
            let words = words(&hello, &refusal, &config.runtime);
            pi.send(&ServerMessage::Rejected(Rejected {
                id: id.clone(),
                re: hello.id,
                v: VERSION,
                words: words.clone(),
            }))
            .await;
            return Err(StartFailure::Final(words));
        }
        pi.send(&ServerMessage::Welcome(Welcome {
            id,
            re: hello.id,
            tools,
            v: VERSION,
            windows: BTreeMap::new(),
        }))
        .await;
        Ok(pi)
    }

    async fn hello(&mut self) -> Result<Hello, StartFailure> {
        loop {
            let Some(line) = self.next_line().await else {
                return Err(StartFailure::Again(
                    "pi exited before it said hello.".to_owned(),
                ));
            };
            match serde_json::from_str::<RuntimeMessage>(&line) {
                Ok(RuntimeMessage::Hello(hello)) => return Ok(hello),
                Ok(_) => {}
                Err(error) => {
                    return Err(StartFailure::Final(format!(
                        "pi said something other than hello: {error}"
                    )));
                }
            }
        }
    }

    /// The next line pi wrote, or `None` once it exited.
    pub(crate) async fn next_line(&mut self) -> Option<String> {
        self.lines.next_line().await.ok().flatten()
    }

    /// Writes `message` as one line; a pi that exited is noticed by
    /// its closed output.
    pub(crate) async fn send(&mut self, message: &ServerMessage) {
        let Ok(mut line) = serde_json::to_vec(message) else {
            return;
        };
        line.push(b'\n');
        let _ = self.input.write_all(&line).await;
    }
}

/// The words of `refusal`.
fn words(
    hello: &Hello,
    refusal: &HelloRefusal,
    runtime: &str,
) -> String {
    match refusal {
        HelloRefusal::Version => format!(
            "pi speaks runtime protocol {}, and this host speaks \
             {VERSION}.",
            hello.v
        ),
        HelloRefusal::OtherRuntime => format!(
            "pi's store belongs to runtime {}, not {runtime}.",
            hello.runtime.as_deref().unwrap_or("none")
        ),
        HelloRefusal::MissingStore => "pi's store is missing, so \
                                       its conversations are lost."
            .to_owned(),
        HelloRefusal::Lacks(capability) => {
            format!(
                "pi cannot do what a host relies on: {capability:?}."
            )
        }
    }
}
