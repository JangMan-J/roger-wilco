//! The host persists a user message with its submitting commandId, not
//! the ACP retry key. Keep that association across connection loss.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufRead, BufReader, Write},
};

#[derive(Serialize, Deserialize)]
enum Entry {
    Sent(String),
    Inserted(String),
    Rejected,
}

#[derive(Default)]
pub(super) struct Receipts {
    file: Option<File>,
    entries: HashMap<String, Entry>,
}

fn digest(text: &str) -> String {
    format!("{:x}", Sha256::digest(text))
}

impl Receipts {
    /// Hold the lock until release. Neither the session ID nor a client key
    /// is a path component, and the journal contains no prompt text.
    pub fn open(&mut self, sid: &str, durable: bool) -> io::Result<()> {
        if !durable || self.file.is_some() {
            return Ok(());
        }
        let dir = crate::state::state_dir()
            .map_err(io::Error::other)?
            .join("msp-receipts");
        let _dir = crate::state::private_directory(&dir)?;
        let file = File::options()
            .create(true)
            .read(true)
            .append(true)
            .open(dir.join(digest(sid)))?;
        file.try_lock()?;
        let mut entries = HashMap::new();
        for line in BufReader::new(&file).lines() {
            let (tag, row): (String, Entry) = serde_json::from_str(&line?)?;
            entries.insert(tag, row);
        }
        self.entries = entries;
        self.file = Some(file);
        Ok(())
    }

    fn record(&mut self, tag: String, row: Entry) -> io::Result<()> {
        if let Some(file) = self.file.as_mut() {
            let mut line = serde_json::to_vec(&(&tag, &row))?;
            line.push(b'\n');
            file.write_all(&line)?;
            file.sync_all()?;
        }
        self.entries.insert(tag, row);
        Ok(())
    }

    pub fn lookup(&self, key: &str) -> Result<Option<&str>, &'static str> {
        match self.entries.get(&digest(key)) {
            Some(Entry::Inserted(id)) => Ok(Some(id)),
            Some(Entry::Sent(_)) => Err("Previous insertion not confirmed; refusing to repeat it"),
            _ => Ok(None),
        }
    }

    pub fn reserve(&mut self, key: &str, id: &str) -> io::Result<()> {
        self.record(digest(key), Entry::Sent(id.into()))
    }

    pub fn settle(&mut self, key: &str, id: Option<&str>) {
        self.confirm(digest(key), id);
    }

    fn confirm(&mut self, tag: String, id: Option<&str>) {
        let row = id.map_or(Entry::Rejected, |id| Entry::Inserted(id.into()));
        if let Err(e) = self.record(tag.clone(), row) {
            // An insertion already happened. Do not report a rejection or
            // allow another dispatch on a storage failure.
            eprintln!("Could not settle MSP receipt: {e}");
            if let Some(id) = id {
                self.entries.insert(tag, Entry::Inserted(id.into()));
            }
        }
    }

    /// The donor can commit the insertion and then lose the reply. Only
    /// promote outstanding reservations for which the donor has evidence.
    pub fn recover(&mut self, reply: &Value) {
        let items = super::lifecycle::items(&reply["history"]);
        let mut recovered = Vec::new();
        for (tag, entry) in &self.entries {
            let Entry::Sent(id) = entry else { continue };
            if reply["session"]["activeTurnId"] == id.as_str()
                || reply["lastTurn"]["turnId"] == id.as_str()
                || items
                    .iter()
                    .any(|item| item["kind"] == "userMessage" && item["commandId"] == id.as_str())
            {
                recovered.push((tag.clone(), id.clone()));
            }
        }
        for (tag, id) in recovered {
            self.confirm(tag, Some(&id));
        }
    }
}
