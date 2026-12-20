//! One pi process: its start, its handshake and its lines.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use agent_runtime_protocol::{
    Capability, Hello, HelloStore, Rejected, RuntimeMessage,
    ServerMessage, ToolSpec, VERSION, Welcome,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::Config;

/// How long pi may take to say `hello`.
const HELLO_WAIT: Duration = Duration::from_secs(60);

/// What a host relies on pi to do (the protocol's capabilities, all
/// but `history`).
const NEEDED: [Capability; 6] = [
    Capability::Operations,
    Capability::Attempts,
    Capability::Admission,
    Capability::Cancel,
    Capability::Recovery,
    Capability::Updates,
];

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
        let mut command = Command::new(&config.node);
        command
            .arg("--disable-warning=ExperimentalWarning")
            .arg(config.pi.join("src/main.ts"))
            .arg("--runtime")
            .arg(&config.runtime)
            .arg("--store")
            .arg(&config.store)
            .args(["--transport", "stdio"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        // The store is made only on the first start, so a store lost
        // later is noticed rather than made empty.
        if !config.store.exists() {
            command.arg("--fresh");
        }
        if let Some(faux) = &config.faux {
            command.arg("--faux").arg(faux);
        }
        let mut child = command.spawn().map_err(|error| {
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
        if let Some(words) = refusal(&hello, &config.runtime) {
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

/// Why `hello` is refused, if it is.
fn refusal(hello: &Hello, runtime: &str) -> Option<String> {
    if !hello.versions.iter().any(|v| v.is_compatible(&VERSION)) {
        return Some(format!(
            "pi speaks runtime protocol {}, and this host speaks \
             {VERSION}.",
            hello.v
        ));
    }
    if hello.store == HelloStore::Missing {
        return Some(
            "pi's store is missing, so its conversations are lost."
                .to_owned(),
        );
    }
    if hello.runtime.as_deref() != Some(runtime) {
        return Some(format!(
            "pi's store belongs to runtime {}, not {runtime}.",
            hello.runtime.as_deref().unwrap_or("none")
        ));
    }
    let missing = NEEDED
        .iter()
        .filter(|needed| !hello.capabilities.contains(needed))
        .map(|needed| format!("{needed:?}"))
        .collect::<Vec<_>>();
    (!missing.is_empty()).then(|| {
        format!(
            "pi cannot do what a host relies on: {}.",
            missing.join(", ")
        )
    })
}
