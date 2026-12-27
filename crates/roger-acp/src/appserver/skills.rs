//! The donor's callable skills for one working directory.
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};

#[derive(PartialEq, Eq)]
struct Skill {
    path: String,
    description: String,
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Skills(BTreeMap<String, Skill>);

impl Skills {
    pub fn read(reply: &Value, cwd: &str) -> Self {
        let mut skills = BTreeMap::new();
        let mut seen = HashSet::new();
        let entries = reply["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|entry| entry["cwd"] == cwd)
            .flat_map(|entry| entry["skills"].as_array().into_iter().flatten());
        for entry in entries {
            let Some(name) = entry["name"].as_str() else {
                continue;
            };
            if entry["enabled"] != true
                || name.is_empty()
                || name == "compact"
                || name.chars().any(char::is_whitespace)
            {
                continue;
            }
            if !seen.insert(name) {
                skills.remove(name);
                continue;
            }
            let Some(path) = entry["path"]
                .as_str()
                .filter(|path| Path::new(path).is_absolute())
            else {
                continue;
            };
            skills.insert(
                name.to_owned(),
                Skill {
                    path: path.into(),
                    description: entry["description"].as_str().unwrap_or_default().into(),
                },
            );
        }
        Self(skills)
    }

    pub fn path(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|skill| skill.path.as_str())
    }

    pub fn commands(&self) -> Value {
        let mut commands = vec![json!({"type":"command","name":"compact",
            "description":"Summarize the conversation to free up context"})];
        commands.extend(self.0.iter().map(
            |(name, skill)| json!({"type":"skill","name":name,"description":skill.description}),
        ));
        Value::Array(commands)
    }
}
