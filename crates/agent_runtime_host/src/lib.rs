//! A host for pi: starts its runtime, answers what it requests
//! through a [`Host`], and streams each turn of a conversation as
//! [`Event`]s.
//!
//! ```no_run
//! # use agent_runtime_host::{Config, Event, Host, Runtime};
//! # use agent_runtime_protocol::ModelRef;
//! # async fn run(config: Config, host: impl Host, model: ModelRef) -> Result<(), agent_runtime_host::Error> {
//! let runtime = Runtime::start(config, host);
//! let chat = runtime.open("canvas-42", model).await?;
//! let mut turn = chat.submit("Draw a heart.").await?;
//! while let Some(event) = turn.next().await {
//!     if let Event::Text(words) = event {
//!         print!("{words}");
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! pi runs as a child process of Node, one JSON message per line on
//! its standard input and output. When it exits, it is started again
//! after a growing delay; its store keeps each conversation, so a
//! turn that was running carries on in the next process. A pi that
//! speaks another protocol version, or lacks a capability a host
//! relies on, is refused and not started again.

mod claude;
mod driver;
mod process;
mod stream;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;

pub use agent_runtime_protocol as protocol;
use agent_runtime_protocol::{
    Credential, Earlier, Item, ModelRef, Picture, Section, Selection,
    ToolSpec, Usage,
};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

pub use crate::claude::{claude_folder, claude_program};
use crate::driver::{Command, Driver};
pub use crate::process::{Store, command};

/// Where pi and its store are, and how to start it.
#[derive(Clone, Debug)]
pub struct Config {
    /// The Node executable.
    pub node: PathBuf,
    /// pi's folder, holding `src/main.ts` and its installed
    /// packages.
    pub pi: PathBuf,
    /// The file pi keeps its conversations in, made on the first
    /// start.
    pub store: PathBuf,
    /// The runtime's ID, which its store records: the same on every
    /// start with this store.
    pub runtime: String,
    /// A faux script answering in place of every model, for tests.
    pub faux: Option<PathBuf>,
}

/// What the host program decides for pi.
///
/// Each method is called with the key the conversation was opened
/// under.
pub trait Host: Send + Sync + 'static {
    /// The tools every conversation offers.
    fn tools(&self) -> Vec<ToolSpec>;

    /// The system prompt, built again before each model call.
    fn system_prompt(
        &self,
        conversation: &str,
    ) -> impl Future<Output = Vec<Section>> + Send;

    /// The model call pi requests for `model`, or the words it is
    /// refused with.
    fn model(
        &self,
        conversation: &str,
        model: &ModelRef,
    ) -> impl Future<Output = Result<Grant, String>> + Send;

    /// Whether a tool call may run. A call that waits on a person
    /// returns once they decide.
    fn allow_tool(
        &self,
        call: &ToolCall,
    ) -> impl Future<Output = Decision> + Send;

    /// Runs an allowed tool call.
    fn run_tool(
        &self,
        call: &ToolCall,
    ) -> impl Future<Output = ToolOutput> + Send;

    /// The stored credential of `provider`, for a provider whose
    /// sign-in pi refreshes itself.
    fn credential(
        &self,
        provider: &str,
    ) -> impl Future<Output = Option<Credential>> + Send {
        let _ = provider;
        async { None }
    }

    /// A credential pi refreshed for `provider`, to store in place of
    /// the old one.
    fn rotated(&self, provider: &str, credential: &Credential) {
        let _ = (provider, credential);
    }

    /// Model output before pi keeps it, with any secret removed.
    fn scrub(&self, value: Value) -> Value {
        value
    }

    /// What one model call used.
    fn charge(&self, conversation: &str, usage: &Usage) {
        let _ = (conversation, usage);
    }
}

/// A model call [`Host::model`] allows.
#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    pub selection: Selection,
    /// The call's credential; none when pi holds the provider's own
    /// sign-in, as with Claude's program.
    pub credential: Option<Credential>,
}

/// Whether a tool call may run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    /// Refused, with the words the model reads.
    Reject(String),
}

/// A tool call the model makes.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    /// The key of the conversation it is made in.
    pub conversation: String,
    pub tool: String,
    pub arguments: BTreeMap<String, Value>,
}

/// What a tool call returns to the model.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolOutput {
    pub text: String,
    pub is_error: bool,
    pub images: Vec<Picture>,
}

/// What happens in a turn, in order.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// Words of the answer, after those already streamed.
    Text(String),
    /// Words of the model's thinking, after those already streamed.
    Thinking(String),
    /// An entry pi keeps: the user's input, an answer, or a tool's
    /// result.
    Kept(Box<Item>),
    /// What one model call used.
    Usage(Usage),
    /// The turn ended with an answer.
    Done,
    /// The turn ended without one, as when it was cancelled.
    Unanswered(Option<String>),
    /// pi was refused or could not be started again; nothing more
    /// runs.
    Failed(String),
}

/// Why pi cannot take a request.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The conversation's turn has not ended.
    #[error("the conversation's turn has not ended")]
    Busy,
    /// No conversation was opened under the key.
    #[error("no conversation `{0}` was opened")]
    Unknown(String),
    /// pi was refused or could not be started again.
    #[error("{0}")]
    Stopped(String),
}

/// A running pi, which starts when it is made and stops once it and
/// every [`Conversation`] and [`Turn`] are dropped.
#[derive(Clone, Debug)]
pub struct Runtime {
    commands: mpsc::UnboundedSender<Command>,
}

impl Runtime {
    /// Starts pi on the current Tokio runtime.
    pub fn start(config: Config, host: impl Host) -> Self {
        let (commands, received) = mpsc::unbounded_channel();
        tokio::spawn(Driver::new(config, host, received).run());
        Self { commands }
    }

    /// The conversation kept under `key`, made on first use with
    /// `model` as its model.
    pub async fn open(
        &self,
        key: &str,
        model: ModelRef,
    ) -> Result<Conversation, Error> {
        self.open_with(key, model, Vec::new()).await
    }

    /// [`Self::open`], with `earlier`, the entries of a conversation
    /// brought in from elsewhere, kept before anything else when the
    /// conversation is made.
    pub async fn open_with(
        &self,
        key: &str,
        model: ModelRef,
        earlier: Vec<Earlier>,
    ) -> Result<Conversation, Error> {
        let (done, answer) = oneshot::channel();
        self.send(Command::Open {
            key: key.to_owned(),
            model,
            earlier,
            done,
        });
        receive(answer).await?;
        Ok(Conversation {
            key: key.to_owned(),
            commands: self.commands.clone(),
        })
    }

    fn send(&self, command: Command) {
        // A driver that ended has answered every request with its
        // reason, so the dropped reply says the rest.
        let _ = self.commands.send(command);
    }
}

/// A conversation pi keeps, by the key it was opened under.
#[derive(Clone, Debug)]
pub struct Conversation {
    key: String,
    commands: mpsc::UnboundedSender<Command>,
}

impl Conversation {
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Starts a turn answering `text`, once the turn before it ended.
    pub async fn submit(&self, text: &str) -> Result<Turn, Error> {
        self.start(None, text, Vec::new()).await
    }

    /// [`Self::submit`] with `images` after the text.
    pub async fn submit_with(
        &self,
        text: &str,
        images: Vec<Picture>,
    ) -> Result<Turn, Error> {
        self.start(None, text, images).await
    }

    /// [`Self::submit`] under the request ID `request`, which pi
    /// admits once: submitted again, by this host or a later one with
    /// the same store, it runs nothing new and the turn ends as the
    /// first did.
    pub async fn submit_as(
        &self,
        request: &str,
        text: &str,
    ) -> Result<Turn, Error> {
        self.start(Some(request.to_owned()), text, Vec::new()).await
    }

    async fn start(
        &self,
        request: Option<String>,
        text: &str,
        images: Vec<Picture>,
    ) -> Result<Turn, Error> {
        let (events, received) = mpsc::unbounded_channel();
        let (done, answer) = oneshot::channel();
        let _ = self.commands.send(Command::Submit {
            key: self.key.clone(),
            request,
            text: text.to_owned(),
            images,
            events,
            done,
        });
        receive(answer).await?;
        Ok(Turn {
            key: self.key.clone(),
            commands: self.commands.clone(),
            events: received,
            ended: false,
        })
    }

    /// Stops the running turn, which then ends unanswered.
    pub fn cancel(&self) {
        let _ = self.commands.send(Command::Cancel {
            key: self.key.clone(),
        });
    }
}

/// One turn of a conversation.
#[derive(Debug)]
pub struct Turn {
    key: String,
    commands: mpsc::UnboundedSender<Command>,
    events: mpsc::UnboundedReceiver<Event>,
    ended: bool,
}

impl Turn {
    /// The next event, or `None` once the turn has ended.
    pub async fn next(&mut self) -> Option<Event> {
        if self.ended {
            return None;
        }
        let event = self.events.recv().await.unwrap_or_else(|| {
            Event::Failed("pi stopped running.".to_owned())
        });
        self.ended = matches!(
            event,
            Event::Done | Event::Unanswered(_) | Event::Failed(_)
        );
        Some(event)
    }

    /// Stops the turn, which then ends unanswered.
    pub fn cancel(&self) {
        let _ = self.commands.send(Command::Cancel {
            key: self.key.clone(),
        });
    }
}

impl Drop for Turn {
    /// A turn dropped before it ended is cancelled: nothing reads it.
    fn drop(&mut self) {
        if !self.ended {
            self.cancel();
        }
    }
}

async fn receive(
    answer: oneshot::Receiver<Result<(), Error>>,
) -> Result<(), Error> {
    answer.await.unwrap_or_else(|_| {
        Err(Error::Stopped("pi stopped running.".to_owned()))
    })
}
