//! Where a donor reports how full its context is, outside `usage_update`.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// JSON pointers to context occupancy in otherwise standard ACPv1 replies.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextUsageSpec {
    /// Tokens in context, within the `session/prompt` result.
    pub used_pointer: String,
    /// Window size, within each entry of the setup reply's `models.availableModels`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_pointer: Option<String>,
}

impl ContextUsageSpec {
    pub fn validate(&self) -> Result<(), String> {
        if [Some(&self.used_pointer), self.size_pointer.as_ref()]
            .into_iter()
            .flatten()
            .all(|p| p.starts_with('/'))
        {
            return Ok(());
        }
        Err("context_usage pointers must be nonempty JSON pointers".into())
    }

    /// Zero means no reading (a donor can answer a compaction that way), not an empty context.
    pub(crate) fn used(&self, result: &Value) -> Option<u64> {
        result
            .pointer(&self.used_pointer)?
            .as_u64()
            .filter(|n| *n > 0)
    }

    pub(crate) fn sizes(&self, setup: &Value) -> HashMap<String, u64> {
        setup["models"]["availableModels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|model| {
                let size = model.pointer(self.size_pointer.as_ref()?)?.as_u64()?;
                Some((model["modelId"].as_str()?.to_owned(), size))
            })
            .collect()
    }
}
