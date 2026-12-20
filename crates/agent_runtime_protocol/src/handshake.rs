//! How a runtime introduces itself and the server accepts it or
//! rejects it.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{ToolSpec, Version};

/// The runtime's first message: the versions it speaks, what it is
/// and what its store records.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    pub adapter: String,
    pub capabilities: Vec<Capability>,
    pub harness: String,
    #[schemars(length(min = 1))]
    pub id: String,
    /// The runtime id its store records; null when there is no
    /// store.
    #[serde(deserialize_with = "Option::deserialize")]
    pub runtime: Option<String>,
    pub store: HelloStore,
    pub v: Version,
    #[schemars(inner(range(min = 1)))]
    pub versions: Vec<Version>,
}

#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema,
)]
pub enum HelloStore {
    #[serde(rename = "created")]
    Created,
    #[serde(rename = "opened")]
    Opened,
    #[serde(rename = "missing")]
    Missing,
}

/// A thing a runtime can do; the server rejects a runtime that lacks
/// one Hamlet needs.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema,
)]
pub enum Capability {
    #[serde(rename = "operations")]
    Operations,
    #[serde(rename = "attempts")]
    Attempts,
    #[serde(rename = "admission")]
    Admission,
    #[serde(rename = "cancel")]
    Cancel,
    #[serde(rename = "recovery")]
    Recovery,
    #[serde(rename = "updates")]
    Updates,
    #[serde(rename = "history")]
    History,
}

impl Capability {
    /// The capabilities a host relies on: all but `history`.
    pub const NEEDED: [Self; 6] = [
        Self::Operations,
        Self::Attempts,
        Self::Admission,
        Self::Cancel,
        Self::Recovery,
        Self::Updates,
    ];
}

/// Why a host refuses a runtime's [`Hello`] for good.
#[derive(Clone, Debug, PartialEq)]
pub enum HelloRefusal {
    /// None of its protocol versions is compatible with
    /// [`crate::VERSION`].
    Version,
    /// Its store records another runtime, or none.
    OtherRuntime,
    MissingStore,
    /// It lacks one of [`Capability::NEEDED`].
    Lacks(Capability),
}

impl Hello {
    /// Why a host starting the runtime `runtime` refuses this hello,
    /// if it does.
    pub fn refusal(&self, runtime: &str) -> Option<HelloRefusal> {
        if !self
            .versions
            .iter()
            .any(|version| crate::VERSION.is_compatible(version))
        {
            Some(HelloRefusal::Version)
        } else if self.runtime.as_deref() != Some(runtime) {
            Some(HelloRefusal::OtherRuntime)
        } else if self.store == HelloStore::Missing {
            Some(HelloRefusal::MissingStore)
        } else {
            Capability::NEEDED
                .into_iter()
                .find(|needed| !self.capabilities.contains(needed))
                .map(HelloRefusal::Lacks)
        }
    }
}

/// The server accepts the runtime, with the tools it runs for the
/// runtime's conversations.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct Welcome {
    #[schemars(length(min = 1))]
    pub id: String,
    #[schemars(length(min = 1))]
    pub re: String,
    pub tools: Vec<ToolSpec>,
    pub v: Version,
    #[schemars(extend("additionalProperties" = {"type": "integer", "format": "uint64", "minimum": 1}))]
    pub windows: BTreeMap<String, u64>,
}

/// The server will not accept the runtime, in words for a chief; the
/// runtime exits.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct Rejected {
    #[schemars(length(min = 1))]
    pub id: String,
    #[schemars(length(min = 1))]
    pub re: String,
    pub v: Version,
    pub words: String,
}
