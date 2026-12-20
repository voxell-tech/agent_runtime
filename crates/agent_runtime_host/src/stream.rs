//! The words of an answer as they grow: pi reports the whole message
//! so far, at most every 100 ms, and the final words only once it
//! keeps the answer.

use agent_runtime_protocol::{Block, Item, ItemKind, Partial};

/// Words of the message being streamed, already reported.
#[derive(Debug, Default)]
pub(crate) struct Stream {
    /// The message's `at`, which a new message changes.
    at: Option<u64>,
    text: String,
    thinking: String,
}

/// Words a message gained since the last report.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Growth {
    pub(crate) text: String,
    pub(crate) thinking: String,
}

impl Stream {
    /// The growth of the message pi is writing.
    pub(crate) fn live(&mut self, partial: &Partial) -> Growth {
        if self.at != Some(partial.at) {
            *self = Self {
                at: Some(partial.at),
                ..Self::default()
            };
        }
        self.grow(&partial.blocks)
    }

    /// The last growth of an answer pi kept, after which the next
    /// message starts afresh.
    pub(crate) fn kept(&mut self, item: &Item) -> Growth {
        if item.kind != ItemKind::Assistant {
            return Growth::default();
        }
        let growth = match &item.blocks {
            Some(blocks) => self.grow(blocks),
            None => self.grow(&[Block::Text {
                text: item.text.clone(),
            }]),
        };
        *self = Self::default();
        growth
    }

    fn grow(&mut self, blocks: &[Block]) -> Growth {
        let mut text = String::new();
        let mut thinking = String::new();
        for block in blocks {
            match block {
                Block::Text { text: words } => text.push_str(words),
                Block::Thinking { thinking: words } => {
                    thinking.push_str(words);
                }
                Block::Call { .. } => {}
            }
        }
        Growth {
            text: after(&mut self.text, text),
            thinking: after(&mut self.thinking, thinking),
        }
    }
}

/// What `now` adds to `told`, which becomes `now`. Words that changed
/// rather than grew are not reported again.
fn after(told: &mut String, now: String) -> String {
    let added = now
        .strip_prefix(told.as_str())
        .map(str::to_owned)
        .unwrap_or_default();
    *told = now;
    added
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partial(at: u64, text: &str) -> Partial {
        Partial {
            at,
            blocks: vec![Block::Text {
                text: text.to_owned(),
            }],
        }
    }

    fn answer(text: &str) -> Item {
        Item {
            at: 0,
            blocks: Some(vec![Block::Text {
                text: text.to_owned(),
            }]),
            call: None,
            details: None,
            entry: "1".to_owned(),
            error: None,
            failure: None,
            kind: ItemKind::Assistant,
            mark: None,
            ms: None,
            request: None,
            stop: None,
            text: text.to_owned(),
            tool: None,
            usage: None,
        }
    }

    #[test]
    fn each_word_is_reported_once_and_the_kept_answer_brings_the_rest()
     {
        let mut stream = Stream::default();
        assert_eq!(stream.live(&partial(1, "Hel")).text, "Hel");
        assert_eq!(
            stream.live(&partial(1, "Hello, wo")).text,
            "lo, wo"
        );
        assert_eq!(
            stream.kept(&answer("Hello, world.")).text,
            "rld."
        );
        // A message after a tool call starts afresh.
        assert_eq!(stream.live(&partial(2, "Done")).text, "Done");
    }

    #[test]
    fn an_answer_kept_before_any_report_is_reported_whole() {
        let mut stream = Stream::default();
        assert_eq!(stream.kept(&answer("Hi.")).text, "Hi.");
    }
}
