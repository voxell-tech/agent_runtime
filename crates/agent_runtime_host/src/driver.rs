//! The task that owns pi: it keeps each conversation's state, routes
//! pi's messages, and starts pi again when it exits.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_runtime_protocol::{
    Allowance, Allowed, Attempt, Cancel, Charged, ConversationKind,
    Create, CredentialRequest, CredentialRequestAction,
    CredentialResult, Earlier, ModelRef, Operation, Picture,
    Rejection, RuntimeMessage, Scrubbed, Sections, ServerMessage,
    Stopped, Submit, VERSION, Verdict,
};
use tokio::sync::{mpsc, oneshot};

use crate::process::{Pi, StartFailure};
use crate::stream::{Growth, Stream};
use crate::{
    Config, Decision, Error, Event, Grant, Host, ToolCall, ToolOutput,
};

/// The wait before pi is started again, doubled after each failure up
/// to [`LAST_DELAY`].
const FIRST_DELAY: Duration = Duration::from_millis(250);
const LAST_DELAY: Duration = Duration::from_secs(10);
/// Starts in a row that fail before pi is given up on.
const MOST_FAILED_STARTS: u32 = 5;

/// A request of the host program's.
pub(crate) enum Command {
    Open {
        key: String,
        model: ModelRef,
        earlier: Vec<Earlier>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    Submit {
        key: String,
        /// The request ID the host program chose, if it did.
        request: Option<String>,
        text: String,
        images: Vec<Picture>,
        events: mpsc::UnboundedSender<Event>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    Cancel {
        key: String,
    },
}

/// A conversation the host program opened.
struct Conversation {
    model: ModelRef,
    earlier: Vec<Earlier>,
    /// pi's ID for it, once pi made it.
    id: Option<String>,
    /// A `create` is on its way to the current pi.
    is_creating: bool,
    /// Opens answered once pi made it.
    waiting: Vec<oneshot::Sender<Result<(), Error>>>,
    turn: Option<Running>,
}

/// The turn a conversation runs.
struct Running {
    /// The input's request ID, which pi admits once however often it
    /// is submitted.
    request: String,
    text: String,
    images: Vec<Picture>,
    /// Submitted to the current pi.
    is_submitted: bool,
    is_cancelled: bool,
    /// pi took the input: what it keeps and writes from then on is
    /// this turn's, and what came before (a new conversation's
    /// earlier entries) is not.
    is_placed: bool,
    events: mpsc::UnboundedSender<Event>,
    stream: Stream,
}

/// A request sent to pi, by its ID.
enum Pending {
    Create(String),
    Submit(String),
}

/// A model call pi was allowed, by its attempt key.
struct Attempted {
    conversation: String,
    provider: String,
}

/// Why serving a pi ended.
enum Ended {
    Exited,
    /// The host program dropped every handle.
    Released,
}

/// IDs of the host's messages.
#[derive(Clone)]
struct Ids(Arc<AtomicU64>);

impl Ids {
    fn next(&self) -> String {
        format!("h{}", self.0.fetch_add(1, Ordering::Relaxed))
    }
}

pub(crate) struct Driver<H> {
    config: Config,
    host: Arc<H>,
    commands: mpsc::UnboundedReceiver<Command>,
    /// Answers of host work, by the pi generation they answer.
    answers: mpsc::UnboundedSender<(u64, ServerMessage)>,
    answered: mpsc::UnboundedReceiver<(u64, ServerMessage)>,
    /// Counts pi processes, so work for one that exited is dropped.
    generation: u64,
    ids: Ids,
    /// Makes request IDs unique across this store's life.
    epoch: u128,
    conversations: HashMap<String, Conversation>,
    /// Keys of conversations by pi's ID.
    keys: HashMap<String, String>,
    attempts: HashMap<String, Attempted>,
    pending: HashMap<String, Pending>,
    /// Why pi was given up on.
    stopped: Option<String>,
}

impl<H: Host> Driver<H> {
    pub(crate) fn new(
        config: Config,
        host: H,
        commands: mpsc::UnboundedReceiver<Command>,
    ) -> Self {
        let (answers, answered) = mpsc::unbounded_channel();
        Self {
            config,
            host: Arc::new(host),
            commands,
            answers,
            answered,
            generation: 0,
            ids: Ids(Arc::new(AtomicU64::new(1))),
            epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|since| since.as_nanos())
                .unwrap_or_default(),
            conversations: HashMap::new(),
            keys: HashMap::new(),
            attempts: HashMap::new(),
            pending: HashMap::new(),
            stopped: None,
        }
    }

    pub(crate) async fn run(mut self) {
        let mut delay = FIRST_DELAY;
        let mut failed = 0;
        loop {
            self.generation += 1;
            match Pi::start(
                &self.config,
                self.host.tools(),
                self.ids.next(),
            )
            .await
            {
                Ok(mut pi) => {
                    failed = 0;
                    delay = FIRST_DELAY;
                    self.flush(&mut pi).await;
                    if let Ended::Released = self.serve(&mut pi).await
                    {
                        return;
                    }
                    self.lost();
                }
                Err(StartFailure::Final(words)) => {
                    return self.stop(words).await;
                }
                Err(StartFailure::Again(words)) => {
                    failed += 1;
                    if failed >= MOST_FAILED_STARTS {
                        return self
                            .stop(format!(
                                "pi failed to start {failed} times: \
                                 {words}"
                            ))
                            .await;
                    }
                }
            }
            let wake = tokio::time::sleep(delay);
            tokio::pin!(wake);
            loop {
                tokio::select! {
                    () = &mut wake => break,
                    command = self.commands.recv() => match command {
                        Some(command) => self.command(command),
                        None => return,
                    },
                }
            }
            delay = (delay * 2).min(LAST_DELAY);
        }
    }

    async fn serve(&mut self, pi: &mut Pi) -> Ended {
        loop {
            tokio::select! {
                line = pi.next_line() => match line {
                    Some(line) => self.receive(&line, pi).await,
                    None => return Ended::Exited,
                },
                Some((generation, message)) = self.answered.recv() => {
                    if generation == self.generation {
                        pi.send(&message).await;
                    }
                }
                command = self.commands.recv() => match command {
                    Some(command) => {
                        self.command(command);
                        self.flush(pi).await;
                    }
                    None => return Ended::Released,
                },
            }
        }
    }

    /// Takes a request of the host program's into the state that
    /// [`Self::flush`] sends.
    fn command(&mut self, command: Command) {
        if let Some(words) = &self.stopped {
            let refused = Err(Error::Stopped(words.clone()));
            match command {
                Command::Open { done, .. }
                | Command::Submit { done, .. } => {
                    let _ = done.send(refused);
                }
                Command::Cancel { .. } => {}
            }
            return;
        }
        match command {
            Command::Open {
                key,
                model,
                earlier,
                done,
            } => {
                let conversation = self
                    .conversations
                    .entry(key)
                    .or_insert_with(|| Conversation {
                        model,
                        earlier,
                        id: None,
                        is_creating: false,
                        waiting: Vec::new(),
                        turn: None,
                    });
                if conversation.id.is_some() {
                    let _ = done.send(Ok(()));
                } else {
                    conversation.waiting.push(done);
                }
            }
            Command::Submit {
                key,
                request,
                text,
                images,
                events,
                done,
            } => {
                let request = request.unwrap_or_else(|| {
                    format!(
                        "{}-{}-{}",
                        self.config.runtime,
                        self.epoch,
                        self.ids.next()
                    )
                });
                let answer = match self.conversations.get_mut(&key) {
                    None => Err(Error::Unknown(key)),
                    Some(Conversation { turn: Some(_), .. }) => {
                        Err(Error::Busy)
                    }
                    Some(conversation) => {
                        conversation.turn = Some(Running {
                            request,
                            text,
                            images,
                            is_submitted: false,
                            is_cancelled: false,
                            is_placed: false,
                            events,
                            stream: Stream::default(),
                        });
                        Ok(())
                    }
                };
                let _ = done.send(answer);
            }
            Command::Cancel { key } => {
                let Some(conversation) =
                    self.conversations.get_mut(&key)
                else {
                    return;
                };
                match &mut conversation.turn {
                    Some(turn) if turn.is_submitted => {
                        turn.is_cancelled = true;
                    }
                    // pi never had it.
                    Some(_) => self.end(
                        &key,
                        Event::Unanswered(Some(
                            "cancelled".to_owned(),
                        )),
                    ),
                    None => {}
                }
            }
        }
    }

    /// Sends pi what it is owed: each conversation not made yet, each
    /// turn not submitted yet, and each cancel.
    async fn flush(&mut self, pi: &mut Pi) {
        let mut out = Vec::new();
        for (key, conversation) in &mut self.conversations {
            let Some(conversation_id) = &conversation.id else {
                if !conversation.is_creating {
                    conversation.is_creating = true;
                    let id = self.ids.next();
                    self.pending.insert(
                        id.clone(),
                        Pending::Create(key.clone()),
                    );
                    out.push(ServerMessage::Create(Create {
                        agent: 1,
                        earlier: conversation.earlier.clone(),
                        kind: ConversationKind::Chat,
                        id,
                        key: key.clone(),
                        model: conversation.model.clone(),
                        v: VERSION,
                    }));
                }
                continue;
            };
            let Some(turn) = &mut conversation.turn else {
                continue;
            };
            if !turn.is_submitted {
                turn.is_submitted = true;
                let id = self.ids.next();
                self.pending
                    .insert(id.clone(), Pending::Submit(key.clone()));
                out.push(ServerMessage::Submit(Submit {
                    content: turn.text.clone(),
                    conversation: conversation_id.clone(),
                    id,
                    images: turn.images.clone(),
                    mark: None,
                    request: turn.request.clone(),
                    steer: false,
                    v: VERSION,
                    window: None,
                }));
            }
            if turn.is_cancelled {
                turn.is_cancelled = false;
                out.push(ServerMessage::Cancel(Cancel {
                    conversation: conversation_id.clone(),
                    id: self.ids.next(),
                    v: VERSION,
                }));
            }
        }
        for message in out {
            pi.send(&message).await;
        }
    }

    /// Forgets what the exited pi was sent, so the next one is sent
    /// it again; it admits each request ID once.
    fn lost(&mut self) {
        self.pending.clear();
        for conversation in self.conversations.values_mut() {
            conversation.is_creating = false;
            if let Some(turn) = &mut conversation.turn {
                turn.is_submitted = false;
            }
        }
    }

    /// Ends every turn and open with `words`, and refuses what comes
    /// after.
    async fn stop(mut self, words: String) {
        for (_, conversation) in self.conversations.drain() {
            for done in conversation.waiting {
                let _ = done.send(Err(Error::Stopped(words.clone())));
            }
            if let Some(turn) = conversation.turn {
                let _ =
                    turn.events.send(Event::Failed(words.clone()));
            }
        }
        self.stopped = Some(words);
        while let Some(command) = self.commands.recv().await {
            self.command(command);
        }
    }

    async fn receive(&mut self, line: &str, pi: &mut Pi) {
        // A line that is not a message is pi's defect, which it
        // reports on its standard error.
        let Ok(message) =
            serde_json::from_str::<RuntimeMessage>(line)
        else {
            return;
        };
        match message {
            RuntimeMessage::Created(created) => {
                let Some(Pending::Create(key)) =
                    self.pending.remove(&created.re)
                else {
                    return;
                };
                self.keys.insert(
                    created.conversation.clone(),
                    key.clone(),
                );
                if let Some(conversation) =
                    self.conversations.get_mut(&key)
                {
                    conversation.id = Some(created.conversation);
                    conversation.is_creating = false;
                    for done in conversation.waiting.drain(..) {
                        let _ = done.send(Ok(()));
                    }
                }
                self.flush(pi).await;
            }
            RuntimeMessage::Admitted(admitted) => {
                let Some(Pending::Submit(key)) =
                    self.pending.remove(&admitted.re)
                else {
                    return;
                };
                // A request admitted before has already ended.
                match admitted.status {
                    agent_runtime_protocol::AdmittedStatus::Done => {
                        self.end(&key, Event::Done);
                    }
                    agent_runtime_protocol::AdmittedStatus::Unanswered => {
                        self.end(&key, Event::Unanswered(admitted.reason));
                    }
                    agent_runtime_protocol::AdmittedStatus::Queued
                    | agent_runtime_protocol::AdmittedStatus::Placed => {
                        if let Some(turn) = self
                            .conversations
                            .get_mut(&key)
                            .and_then(|conversation| conversation.turn.as_mut())
                        {
                            turn.is_placed = true;
                        }
                    }
                }
            }
            RuntimeMessage::Error(error) => {
                let Some(re) = error.re else { return };
                match self.pending.remove(&re) {
                    Some(Pending::Create(key)) => {
                        if let Some(conversation) =
                            self.conversations.get_mut(&key)
                        {
                            for done in conversation.waiting.drain(..)
                            {
                                let _ =
                                    done.send(Err(Error::Stopped(
                                        error.message.clone(),
                                    )));
                            }
                        }
                    }
                    Some(Pending::Submit(key)) => {
                        self.end(&key, Event::Failed(error.message));
                    }
                    None => {}
                }
            }
            RuntimeMessage::Live(live) => {
                if let (Some(partial), Some(turn)) =
                    (&live.partial, self.turn_of(&live.conversation))
                    && turn.is_placed
                {
                    let growth = turn.stream.live(partial);
                    tell(turn, growth);
                }
            }
            RuntimeMessage::Kept(kept) => {
                if let Some(turn) = self.turn_of(&kept.conversation) {
                    if kept.item.request.as_ref()
                        == Some(&turn.request)
                    {
                        turn.is_placed = true;
                    }
                    if !turn.is_placed {
                        return;
                    }
                    let growth = turn.stream.kept(&kept.item);
                    tell(turn, growth);
                    let _ = turn
                        .events
                        .send(Event::Kept(Box::new(kept.item)));
                }
            }
            RuntimeMessage::Settled(settled) => {
                let Some(key) =
                    self.keys.get(&settled.conversation).cloned()
                else {
                    return;
                };
                let is_this_turn = self
                    .conversations
                    .get(&key)
                    .and_then(|conversation| {
                        conversation.turn.as_ref()
                    })
                    .is_some_and(|turn| {
                        turn.request == settled.request
                    });
                if is_this_turn {
                    let event = match settled.status {
                        agent_runtime_protocol::SettledStatus::Done => Event::Done,
                        agent_runtime_protocol::SettledStatus::Unanswered => {
                            Event::Unanswered(settled.reason)
                        }
                    };
                    self.end(&key, event);
                }
            }
            RuntimeMessage::Prompt(prompt) => {
                let key =
                    self.keys.get(&prompt.conversation).cloned();
                let (host, id) = (self.host.clone(), self.ids.next());
                self.spawn(async move {
                    let sections = match key {
                        Some(key) => host.system_prompt(&key).await,
                        None => Vec::new(),
                    };
                    ServerMessage::Sections(Sections {
                        id,
                        re: prompt.id,
                        sections,
                        v: VERSION,
                    })
                });
            }
            RuntimeMessage::Attempt(attempt) => self.attempt(attempt),
            RuntimeMessage::CredentialRequest(request) => {
                self.credential(request);
            }
            RuntimeMessage::Allow(allow) => {
                let call =
                    self.keys.get(&allow.conversation).map(|key| {
                        ToolCall {
                            conversation: key.clone(),
                            tool: allow.tool,
                            arguments: allow.arguments,
                        }
                    });
                let (host, id) = (self.host.clone(), self.ids.next());
                self.spawn(async move {
                    let decision = match call {
                        Some(call) => host.allow_tool(&call).await,
                        None => Decision::Reject(UNKNOWN.to_owned()),
                    };
                    match decision {
                        Decision::Allow => {
                            ServerMessage::Allowed(Allowed {
                                id,
                                re: allow.id,
                                v: VERSION,
                            })
                        }
                        Decision::Reject(words) => {
                            ServerMessage::Rejection(Rejection {
                                id,
                                re: allow.id,
                                v: VERSION,
                                words,
                            })
                        }
                    }
                });
            }
            RuntimeMessage::Operation(operation) => {
                self.operation(operation);
            }
            RuntimeMessage::Scrub(scrub) => {
                let value = self.host.scrub(scrub.value);
                pi.send(&ServerMessage::Scrubbed(Scrubbed {
                    id: self.ids.next(),
                    re: scrub.id,
                    v: VERSION,
                    value,
                }))
                .await;
            }
            RuntimeMessage::Usage(report) => {
                if let Some(attempted) =
                    self.attempts.get(&report.key)
                {
                    let key = attempted.conversation.clone();
                    self.host.charge(&key, &report.usage);
                    if let Some(turn) =
                        self.conversations.get_mut(&key).and_then(
                            |conversation| conversation.turn.as_mut(),
                        )
                    {
                        let _ = turn
                            .events
                            .send(Event::Usage(report.usage));
                    }
                }
                pi.send(&ServerMessage::Charged(Charged {
                    id: self.ids.next(),
                    re: report.id,
                    v: VERSION,
                }))
                .await;
            }
            RuntimeMessage::Yield(answer) => {
                pi.send(&ServerMessage::Verdict(Verdict {
                    compact: None,
                    id: self.ids.next(),
                    notice: None,
                    re: answer.id,
                    v: VERSION,
                    words: None,
                }))
                .await;
            }
            _ => {}
        }
    }

    fn attempt(&mut self, attempt: Attempt) {
        let key = self.keys.get(&attempt.conversation).cloned();
        if let Some(key) = &key {
            self.attempts.insert(
                attempt.key.clone(),
                Attempted {
                    conversation: key.clone(),
                    provider: attempt.model.provider.clone(),
                },
            );
        }
        let (host, id) = (self.host.clone(), self.ids.next());
        self.spawn(async move {
            let granted = match key {
                Some(key) => host.model(&key, &attempt.model).await,
                None => Err(UNKNOWN.to_owned()),
            };
            match granted {
                Ok(Grant {
                    selection,
                    credential,
                }) => ServerMessage::Allowance(Allowance {
                    credential,
                    id,
                    re: attempt.id,
                    selection,
                    v: VERSION,
                }),
                Err(words) => ServerMessage::Stopped(Stopped {
                    id,
                    notice: None,
                    re: attempt.id,
                    v: VERSION,
                    words,
                }),
            }
        });
    }

    fn credential(&mut self, request: CredentialRequest) {
        let provider = self
            .attempts
            .get(&request.scope)
            .map(|attempted| attempted.provider.clone());
        let (host, id, lease) =
            (self.host.clone(), self.ids.next(), self.ids.next());
        self.spawn(async move {
            let mut result = CredentialResult {
                credential: None,
                error: None,
                id,
                lease: None,
                re: request.id,
                v: VERSION,
            };
            match (request.action, provider) {
                (
                    CredentialRequestAction::Release
                    | CredentialRequestAction::End,
                    _,
                ) => {}
                (_, None) => {
                    result.error = Some(
                        "No model call holds this credential."
                            .to_owned(),
                    );
                }
                (CredentialRequestAction::Read, Some(provider)) => {
                    result.credential =
                        host.credential(&provider).await;
                }
                (
                    CredentialRequestAction::Acquire,
                    Some(provider),
                ) => {
                    result.credential =
                        host.credential(&provider).await;
                    result.lease = Some(lease);
                }
                (CredentialRequestAction::Commit, Some(provider)) => {
                    if let Some(credential) = &request.credential {
                        host.rotated(&provider, credential);
                    }
                    result.credential = request.credential;
                }
            }
            ServerMessage::CredentialResult(result)
        });
    }

    fn operation(&mut self, operation: Operation) {
        let call =
            self.keys.get(&operation.conversation).map(|key| {
                ToolCall {
                    conversation: key.clone(),
                    tool: operation.tool,
                    arguments: operation.arguments,
                }
            });
        let (host, id) = (self.host.clone(), self.ids.next());
        self.spawn(async move {
            let output = match call {
                Some(call) => host.run_tool(&call).await,
                None => ToolOutput {
                    text: UNKNOWN.to_owned(),
                    is_error: true,
                    images: Vec::new(),
                },
            };
            ServerMessage::Result(agent_runtime_protocol::Result {
                details: None,
                diagnostics: None,
                error: output.is_error,
                id,
                images: output.images,
                re: operation.id,
                text: output.text,
                v: VERSION,
            })
        });
    }

    /// Runs host work apart, sending its answer to the pi that asked.
    fn spawn(
        &self,
        work: impl Future<Output = ServerMessage> + Send + 'static,
    ) {
        let (answers, generation) =
            (self.answers.clone(), self.generation);
        tokio::spawn(async move {
            let _ = answers.send((generation, work.await));
        });
    }

    fn turn_of(
        &mut self,
        conversation: &str,
    ) -> Option<&mut Running> {
        let key = self.keys.get(conversation)?;
        self.conversations.get_mut(key)?.turn.as_mut()
    }

    /// Ends the turn of `key` with `event`.
    fn end(&mut self, key: &str, event: Event) {
        let Some(conversation) = self.conversations.get_mut(key)
        else {
            return;
        };
        if let Some(turn) = conversation.turn.take() {
            let _ = turn.events.send(event);
        }
        self.attempts
            .retain(|_, attempted| attempted.conversation != key);
    }
}

/// The words for a request about a conversation no handle opened,
/// such as one a host program that exited was running.
const UNKNOWN: &str =
    "No conversation of this host's is open under it.";

fn tell(turn: &Running, growth: Growth) {
    if !growth.thinking.is_empty() {
        let _ = turn.events.send(Event::Thinking(growth.thinking));
    }
    if !growth.text.is_empty() {
        let _ = turn.events.send(Event::Text(growth.text));
    }
}
