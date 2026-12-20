//! Turns through the real pi, on its faux model. They need Node and
//! `npm ci --prefix pi`; `AGENT_RUNTIME_NODE` names a Node other than
//! the one on the path.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_runtime_host::protocol::{
    ModelRef, Price, Section, Selection, ToolSpec, ToolSpecReplay,
};
use agent_runtime_host::{
    Config, Decision, Error, Event, Grant, Host, Runtime, ToolCall,
    ToolOutput,
};
use serde_json::json;

/// A host offering the tool `echo`, which returns its `text`.
#[derive(Clone, Default)]
struct Echo {
    refuses: bool,
    ran: Arc<Mutex<Vec<ToolCall>>>,
}

impl Host for Echo {
    fn tools(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            description: "Returns its text.".to_owned(),
            name: "echo".to_owned(),
            parameters: serde_json::from_value(json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
            }))
            .unwrap(),
            replay: ToolSpecReplay::Safe,
            retain: None,
        }]
    }

    async fn system_prompt(&self, _: &str) -> Vec<Section> {
        vec![Section {
            name: "test".to_owned(),
            text: "Be brief.".to_owned(),
        }]
    }

    async fn model(
        &self,
        _: &str,
        model: &ModelRef,
    ) -> Result<Grant, String> {
        Ok(Grant {
            selection: Selection {
                context_window: Some(200_000),
                effort: None,
                fast: false,
                builtins: Vec::new(),
                images: false,
                max_tokens: Some(4_000),
                model: model.clone(),
                price: Price {
                    cache_read: 0.0,
                    cache_write: 0.0,
                    input: 0.0,
                    output: 0.0,
                },
            },
            credential: None,
        })
    }

    async fn allow_tool(&self, _: &ToolCall) -> Decision {
        if self.refuses {
            Decision::Reject("Not here.".to_owned())
        } else {
            Decision::Allow
        }
    }

    async fn run_tool(&self, call: &ToolCall) -> ToolOutput {
        self.ran.lock().unwrap().push(call.clone());
        ToolOutput {
            text: call.arguments["text"]
                .as_str()
                .unwrap_or("")
                .to_owned(),
            ..ToolOutput::default()
        }
    }
}

fn faux() -> ModelRef {
    ModelRef {
        base_url: None,
        id: "faux-1".to_owned(),
        provider: "faux".to_owned(),
    }
}

/// A scratch folder holding the faux script `script`.
struct Scratch {
    folder: PathBuf,
}

impl Scratch {
    fn new(name: &str, script: serde_json::Value) -> Self {
        let folder = std::env::temp_dir().join(format!(
            "agent-runtime-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("faux.json"), script.to_string())
            .unwrap();
        Self { folder }
    }

    fn config(&self, pi: &Path) -> Config {
        Config {
            node: std::env::var_os("AGENT_RUNTIME_NODE")
                .map_or_else(|| PathBuf::from("node"), PathBuf::from),
            pi: pi.to_owned(),
            store: self.folder.join("store.sqlite"),
            runtime: "test".to_owned(),
            faux: Some(self.folder.join("faux.json")),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

fn pi() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../pi")
}

/// Every event of `turn`, waiting at most a minute.
async fn events(turn: &mut agent_runtime_host::Turn) -> Vec<Event> {
    let mut all = Vec::new();
    tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(event) = turn.next().await {
            all.push(event);
        }
    })
    .await
    .expect("the turn ended in time");
    all
}

fn text(events: &[Event]) -> String {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Text(words) => Some(words.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_streams_its_answer_in_pieces_and_ends_done() {
    let answer =
        "The quick brown fox jumps over the lazy dog, twice over.";
    let scratch = Scratch::new(
        "stream",
        json!({ "responses": [answer], "tokensPerSecond": 40 }),
    );
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let mut turn = chat.submit("Say it.").await.unwrap();
    let all = events(&mut turn).await;
    assert_eq!(text(&all), answer);
    let pieces =
        all.iter().filter(|e| matches!(e, Event::Text(_))).count();
    assert!(pieces > 1, "{all:?}");
    assert_eq!(all.last(), Some(&Event::Done));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_allowed_tool_runs_and_its_result_reaches_the_model() {
    let scratch = Scratch::new(
        "tool",
        json!({ "responses": [
            { "calls": [{ "name": "echo", "arguments": { "text": "hi" } }] },
            "It said hi.",
        ] }),
    );
    let host = Echo::default();
    let runtime = Runtime::start(scratch.config(&pi()), host.clone());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let all =
        events(&mut chat.submit("Echo hi.").await.unwrap()).await;
    assert_eq!(text(&all), "It said hi.");
    let ran = host.ran.lock().unwrap().clone();
    assert_eq!(
        ran,
        vec![ToolCall {
            conversation: "chat".to_owned(),
            tool: "echo".to_owned(),
            arguments: BTreeMap::from([(
                "text".to_owned(),
                json!("hi")
            )]),
        }]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_tool_does_not_run() {
    let scratch = Scratch::new(
        "refused",
        json!({ "responses": [
            { "calls": [{ "name": "echo", "arguments": { "text": "hi" } }] },
            "It was refused.",
        ] }),
    );
    let host = Echo {
        refuses: true,
        ..Echo::default()
    };
    let runtime = Runtime::start(scratch.config(&pi()), host.clone());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let all =
        events(&mut chat.submit("Echo hi.").await.unwrap()).await;
    assert_eq!(text(&all), "It was refused.");
    assert!(host.ran.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_turn_ends_unanswered_and_the_next_one_runs() {
    let scratch = Scratch::new(
        "cancel",
        json!({ "responses": [
            { "text": "Never.", "holdUntil": "never" },
            "Again.",
        ] }),
    );
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let mut turn = chat.submit("Wait.").await.unwrap();
    assert_eq!(
        chat.submit("Too soon.").await.unwrap_err(),
        Error::Busy
    );
    // The model call is waiting by then.
    tokio::time::sleep(Duration::from_secs(2)).await;
    turn.cancel();
    let all = events(&mut turn).await;
    assert!(
        matches!(all.last(), Some(Event::Unanswered(_))),
        "{all:?}"
    );
    let again =
        events(&mut chat.submit("Again.").await.unwrap()).await;
    assert_eq!(text(&again), "Again.");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_carries_on_after_pi_exits() {
    let answer = "Answered by the next pi.";
    let scratch = Scratch::new(
        "restart",
        json!({ "responses": [{ "text": answer, "holdUntil": "go" }] }),
    );
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let mut turn = chat.submit("Go.").await.unwrap();
    // The model call is waiting; pi is killed under it, and the next
    // pi makes it again from its store.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let killed = std::process::Command::new("pkill")
        .args(["-KILL", "-f"])
        .arg(scratch.folder.join("store.sqlite"))
        .status()
        .unwrap();
    assert!(killed.success());
    tokio::time::sleep(Duration::from_secs(2)).await;
    std::fs::write(scratch.folder.join("go"), "").unwrap();
    let all = events(&mut turn).await;
    assert_eq!(text(&all), answer);
    assert_eq!(all.last(), Some(&Event::Done));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pi_speaking_another_protocol_version_is_refused() {
    let scratch = Scratch::new("version", json!({ "responses": [] }));
    let old =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/old_pi");
    let runtime =
        Runtime::start(scratch.config(&old), Echo::default());
    let refused = runtime.open("chat", faux()).await.unwrap_err();
    assert!(
        matches!(&refused, Error::Stopped(words) if words.contains("9.0.0")),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_submitted_again_under_its_request_id_runs_once() {
    let scratch = Scratch::new(
        "once",
        json!({ "responses": ["Done once.", "Done twice."] }),
    );
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let chat = runtime.open("chat", faux()).await.unwrap();
    let first = events(
        &mut chat.submit_as("task-1", "Do it.").await.unwrap(),
    )
    .await;
    assert_eq!(text(&first), "Done once.");
    let again = events(
        &mut chat.submit_as("task-1", "Do it.").await.unwrap(),
    )
    .await;
    assert_eq!(again, vec![Event::Done]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_dropped_before_it_ends_is_cancelled() {
    let scratch = Scratch::new(
        "dropped",
        json!({ "responses": [
            { "text": "Never.", "holdUntil": "never" },
            "Again.",
        ] }),
    );
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let earlier = vec![agent_runtime_host::protocol::Earlier::User {
        at: 1,
        mark: agent_runtime_host::protocol::Mark {
            data: BTreeMap::new(),
            kind: "test".to_owned(),
        },
        text: "Before.".to_owned(),
    }];
    let chat =
        runtime.open_with("chat", faux(), earlier).await.unwrap();
    let turn = chat.submit("Wait.").await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(turn);
    let mut again = None;
    for _ in 0..100 {
        match chat.submit("Again.").await {
            Ok(turn) => {
                again = Some(turn);
                break;
            }
            Err(Error::Busy) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(other) => panic!("{other:?}"),
        }
    }
    let all =
        events(&mut again.expect("the dropped turn ended")).await;
    assert_eq!(text(&all), "Again.");
}

#[tokio::test(flavor = "multi_thread")]
async fn earlier_entries_come_before_the_turn_and_are_not_part_of_it()
{
    let scratch =
        Scratch::new("earlier", json!({ "responses": ["Now."] }));
    let runtime =
        Runtime::start(scratch.config(&pi()), Echo::default());
    let mark = agent_runtime_host::protocol::Mark {
        data: BTreeMap::new(),
        kind: "test".to_owned(),
    };
    let earlier = vec![
        agent_runtime_host::protocol::Earlier::User {
            at: 1,
            mark,
            text: "Before.".to_owned(),
        },
        agent_runtime_host::protocol::Earlier::Assistant {
            at: 2,
            model: "elsewhere".to_owned(),
            source: "test".to_owned(),
            text: "Then.".to_owned(),
        },
    ];
    let chat =
        runtime.open_with("chat", faux(), earlier).await.unwrap();
    let all =
        events(&mut chat.submit("And now?").await.unwrap()).await;
    assert_eq!(text(&all), "Now.");
}
