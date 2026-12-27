//! Authority on one v2 connection. Only live patches grant a cancel; a replayed cursor
//! is current.
//! Acceptance is not an outcome; a foreground stop does not finish other work.
use agent_client_protocol::{schema::MaybeUndefined, v2::schema::*};
use std::collections::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct Work {
    sessions: HashMap<SessionId, Session>,
    rewind: bool,
}

#[derive(Clone, Default)]
struct Session {
    parent: Option<SessionId>,
    // One response activates the whole tree, but markers are per session.
    sync: Option<(SessionId, bool)>,
    prior: Option<Box<Session>>,
    touched: bool,
    replaying: bool,
    rewinding: Option<CursorId>,
    items: HashMap<Item, Entry>,
    // Index of the next new item. Removing a child leaves a gap.
    next: usize,
    cursors: HashMap<CursorId, Cursor>,
    rewound: HashSet<CursorId>,
    invalid: HashSet<CursorId>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Item {
    User(MessageId),
    Answer(MessageId),
    Thought(MessageId),
    Message(MessageId),
    Compaction(CompactionId),
    Tool(ToolCallId),
    Terminal(TerminalId),
    Child(SessionId),
}

#[derive(Clone)]
struct Entry {
    index: usize,
    cancel: bool,
    finished: bool,
}

#[derive(Clone)]
struct Cursor {
    anchor: usize,
    keep: usize,
    rewind: bool,
}

impl Work {
    pub(super) fn known(&self, id: &SessionId) -> bool {
        self.sessions.contains_key(id)
    }

    // A child session and its individual tools have independent grants.
    pub(super) fn can_cancel(&self, id: &SessionId) -> bool {
        // A root can already report live work while its resume reply is
        // waiting for the catalog. Only descendants wait for the root reply.
        let Some(session) = self.sessions.get(id) else {
            return false;
        };
        session.parent.as_ref().is_none_or(|parent| {
            session.sync.is_none()
                && self
                    .active(parent)
                    .is_ok_and(|s| s.check(Item::Child(id.clone())).is_ok())
        })
    }

    pub(super) fn is_unauthorized_child(&self, id: &SessionId) -> bool {
        self.sessions
            .get(id)
            .is_some_and(|s| s.parent.is_some() && !self.can_cancel(id))
    }

    pub(super) fn request(&mut self, req: &ClientRequest) -> Result<(), Error> {
        use ClientRequest::*;
        let root_only = match req {
            PromptRequest(p) => Some(&p.session_id),
            ResumeSessionRequest(p) => Some(&p.session_id),
            CloseSessionRequest(p) => Some(&p.session_id),
            DeleteSessionRequest(p) => Some(&p.session_id),
            ArchiveSessionRequest(p) => Some(&p.session_id),
            UnarchiveSessionRequest(p) => Some(&p.session_id),
            ForkSessionRequest(p) => Some(&p.session_id),
            RewindSessionRequest(p) => Some(&p.session_id),
            SetSessionTitleRequest(p) => Some(&p.session_id),
            SetSessionConfigOptionRequest(p) => Some(&p.session_id),
            _ => None,
        };
        if root_only.is_some_and(|id| self.sessions.get(id).is_some_and(|s| s.parent.is_some())) {
            return Err(Error::invalid_params());
        }
        match req {
            CancelToolCallRequest(p) => self
                .active(&p.session_id)?
                .check(Item::Tool(p.tool_call_id.clone()))?,
            CancelTerminalRequest(p) => self
                .active(&p.session_id)?
                .check(Item::Terminal(p.terminal_id.clone()))?,
            RewindSessionRequest(p) => {
                let s = self
                    .sessions
                    .get_mut(&p.session_id)
                    .filter(|s| s.sync.is_none())
                    .ok_or_else(|| Error::session_not_found(p.session_id.clone()))?;
                if !self.rewind
                    || s.rewinding.is_some()
                    || !s.cursors.get(&p.cursor_id).is_some_and(|c| c.rewind)
                {
                    return Err(Error::invalid_params());
                }
                s.rewinding = Some(p.cursor_id.clone());
            }
            ResumeSessionRequest(p) => {
                if p.replay_from.is_some()
                    && self
                        .sessions
                        .get(&p.session_id)
                        .is_some_and(|s| matches!(&s.sync, Some((_, true))))
                {
                    return Err(Error::invalid_request());
                }
                let prior = self.take_root(&p.session_id);
                // A replay reports the history and its cursors anew. Without one,
                // the host keeps what it holds.
                let kept = prior.as_ref().filter(|_| p.replay_from.is_none());
                self.sessions.insert(
                    p.session_id.clone(),
                    Session {
                        sync: Some((p.session_id.clone(), p.replay_from.is_some())),
                        replaying: p.replay_from.is_some(),
                        ..kept.map(Session::settled).unwrap_or_default()
                    },
                );
                if let Some(session) = self.sessions.get_mut(&p.session_id) {
                    session.prior = prior.map(Box::new);
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn success(
        &mut self,
        req: &ClientRequest,
        res: &AgentResponse,
    ) -> Result<(), Error> {
        use ClientRequest::*;
        match (req, res) {
            (InitializeRequest(p), _) => {
                self.configure_initialize(
                    p.capabilities
                        .session
                        .as_ref()
                        .is_some_and(|c| c.rewind.is_some()),
                );
            }
            (_, AgentResponse::NewSessionResponse(r)) => self.open(&r.session_id),
            (_, AgentResponse::ForkSessionResponse(r)) => self.open(&r.session_id),
            (ResumeSessionRequest(p), _) => {
                self.finish_resume(&p.session_id);
            }
            (CloseSessionRequest(p), _) => self.close(&p.session_id),
            (ArchiveSessionRequest(p), _) => self.close(&p.session_id),
            (DeleteSessionRequest(p), _) => self.close(&p.session_id),
            (RewindSessionRequest(p), _) => {
                let Some(s) = self.sessions.get_mut(&p.session_id) else {
                    return Err(Error::internal_error());
                };
                s.rewinding = None;
                if !s.rewound.remove(&p.cursor_id) {
                    return Err(Error::internal_error());
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn configure_initialize(&mut self, rewind: bool) {
        self.rewind = rewind;
        self.sessions.clear();
    }

    pub(super) fn finish_resume(&mut self, root_id: &SessionId) {
        for s in self
            .sessions
            .values_mut()
            .filter(|s| s.sync.as_ref().is_some_and(|(root, _)| root == root_id))
        {
            s.sync = None;
            s.prior = None;
            s.replaying = false;
        }
    }

    pub(super) fn fail(&mut self, req: &ClientRequest) {
        use ClientRequest::*;
        match req {
            ResumeSessionRequest(p) => {
                let restore = self
                    .sessions
                    .get_mut(&p.session_id)
                    .filter(|s| s.sync.is_some() && !s.touched)
                    .and_then(|s| s.prior.take());
                self.close(&p.session_id);
                if let Some(mut prior) = restore {
                    prior.prior = None;
                    self.sessions.insert(p.session_id.clone(), *prior);
                }
            }
            RewindSessionRequest(p) => {
                if let Some(s) = self.sessions.get_mut(&p.session_id) {
                    s.rewinding = None;
                    s.rewound.remove(&p.cursor_id);
                    // A resume sent since may still fail and restore this one.
                    if let Some(prior) = &mut s.prior {
                        prior.rewinding = None;
                    }
                }
            }
            _ => {}
        }
    }

    fn active(&self, id: &SessionId) -> Result<&Session, Error> {
        self.sessions
            .get(id)
            .filter(|s| s.sync.is_none())
            .ok_or_else(|| Error::session_not_found(id.clone()))
    }

    pub(super) fn open(&mut self, id: &SessionId) {
        self.sessions.insert(id.clone(), Session::default());
    }

    fn take_root(&mut self, id: &SessionId) -> Option<Session> {
        let mut root = self.sessions.remove(id)?;
        let mut pending = Vec::new();
        for item in root.items.keys() {
            if let Item::Child(child) = item {
                pending.push(child.clone());
            }
        }
        while let Some(child_id) = pending.pop() {
            if let Some(child) = self.sessions.remove(&child_id) {
                for item in child.items.into_keys() {
                    if let Item::Child(grand) = item {
                        pending.push(grand);
                    }
                }
            }
        }
        if root.sync.is_some() && !root.touched {
            return root.prior.take().map(|b| *b);
        }
        root.items.retain(|item, _| !matches!(item, Item::Child(_)));
        Some(root)
    }

    pub(super) fn close(&mut self, id: &SessionId) {
        let mut pending = vec![id.clone()];
        while let Some(s) = pending.pop() {
            if let Some(session) = self.sessions.remove(&s) {
                for item in session.items.into_keys() {
                    if let Item::Child(child) = item {
                        pending.push(child);
                    }
                }
            }
        }
    }

    // Donor process loss drops live grants and descendants of that process
    // while keeping the host's public root session bound across private resume.
    pub(super) fn disconnect(&mut self, id: &SessionId) {
        let is_root = self.sessions.get(id).is_some_and(|s| s.parent.is_none());
        self.close(id);
        if is_root {
            self.open(id);
        }
    }

    pub(super) fn agent_request(&mut self, req: &AgentRequest) {
        let AgentRequest::RequestPermissionRequest(p) = req else {
            return;
        };
        let Some(RequestPermissionSubject::ToolCall(subject)) = &p.subject else {
            return;
        };
        let Some(s) = self.sessions.get_mut(&p.session_id) else {
            return;
        };
        s.touched = true;
        let live = !s.replaying;
        let tc = &subject.tool_call;
        let entry = s.item(Item::Tool(tc.tool_call_id.clone()));
        entry.finished |= matches!(
            tc.status,
            MaybeUndefined::Value(
                ToolCallStatus::Completed | ToolCallStatus::Failed | ToolCallStatus::Cancelled
            )
        );
        if live && !tc.capabilities.is_undefined() {
            entry.cancel =
                matches!(&tc.capabilities, MaybeUndefined::Value(c) if c.cancel.is_some());
        }
    }

    pub(super) fn event(&mut self, note: &AgentNotification) {
        let AgentNotification::UpdateSessionNotification(n) = note else {
            return;
        };
        let Some(s) = self.sessions.get_mut(&n.session_id) else {
            return;
        };
        s.touched = true;
        use SessionUpdate::*;
        match &n.update {
            ReplayComplete(_) => s.replaying = false,
            CursorUpdate(p) => s.cursor(p),
            SessionRewound(p) => {
                let live = !s.replaying;
                for child in s.cut(&p.cursor_id, live) {
                    self.close(&child);
                }
            }
            SubagentUpdate(p) => {
                if p.session_id == n.session_id {
                    return;
                }
                let live = !s.replaying;
                let child = s.item(Item::Child(p.session_id.clone()));
                if live && !p.capabilities.is_undefined() {
                    child.cancel =
                        matches!(&p.capabilities, MaybeUndefined::Value(c) if c.cancel.is_some());
                }
                // A child announced after the parent's marker still has
                // its own history to finish before any grant is current.
                let sync = s.sync.clone();
                self.sessions
                    .entry(p.session_id.clone())
                    .or_insert_with(|| Session {
                        parent: Some(n.session_id.clone()),
                        replaying: matches!(sync, Some((_, true))),
                        sync,
                        ..Session::default()
                    });
            }
            ToolCallUpdate(p) => {
                let live = !s.replaying;
                let entry = s.item(Item::Tool(p.tool_call_id.clone()));
                entry.finished |= matches!(
                    p.status,
                    MaybeUndefined::Value(
                        ToolCallStatus::Completed
                            | ToolCallStatus::Failed
                            | ToolCallStatus::Cancelled
                    )
                );
                if live && !p.capabilities.is_undefined() {
                    entry.cancel =
                        matches!(&p.capabilities, MaybeUndefined::Value(c) if c.cancel.is_some());
                }
            }
            TerminalUpdate(p) => {
                let live = !s.replaying;
                let entry = s.item(Item::Terminal(p.terminal_id.clone()));
                entry.finished |= matches!(p.exit_status, MaybeUndefined::Value(_));
                if live && !p.capabilities.is_undefined() {
                    entry.cancel =
                        matches!(&p.capabilities, MaybeUndefined::Value(c) if c.cancel.is_some());
                }
            }
            update => {
                let item = match update {
                    UserMessageChunk(p) => Item::User(p.message_id.clone()),
                    UserMessage(p) => Item::User(p.message_id.clone()),
                    AgentMessageChunk(p) => Item::Answer(p.message_id.clone()),
                    AgentMessage(p) => Item::Answer(p.message_id.clone()),
                    AgentThoughtChunk(p) => Item::Thought(p.message_id.clone()),
                    AgentThought(p) => Item::Thought(p.message_id.clone()),
                    SessionMessageChunk(p) => Item::Message(p.message_id.clone()),
                    SessionMessage(p) => Item::Message(p.message_id.clone()),
                    CompactionUpdate(p) => Item::Compaction(p.compaction_id.clone()),
                    CompactionSummaryChunk(p) => Item::Compaction(p.compaction_id.clone()),
                    ToolCallContentChunk(p) => Item::Tool(p.tool_call_id.clone()),
                    TerminalOutputChunk(p) => Item::Terminal(p.terminal_id.clone()),
                    _ => return,
                };
                s.item(item);
            }
        }
    }
}

impl Session {
    // What outlives a resume without replay: positions, not permission to cancel.
    fn settled(&self) -> Self {
        let mut kept = Self {
            rewinding: self.rewinding.clone(),
            items: self.items.clone(),
            next: self.next,
            cursors: self.cursors.clone(),
            rewound: self.rewound.clone(),
            invalid: self.invalid.clone(),
            ..Self::default()
        };
        for entry in kept.items.values_mut() {
            entry.cancel = false;
        }
        kept
    }

    fn check(&self, item: Item) -> Result<(), Error> {
        if self
            .items
            .get(&item)
            .is_some_and(|e| e.cancel && !e.finished)
        {
            Ok(())
        } else {
            Err(Error::invalid_params())
        }
    }

    // First appearance fixes the order. Patches and delayed cursor announcements
    // do not move an entity. No transcript content is kept.
    fn item(&mut self, item: Item) -> &mut Entry {
        let next = &mut self.next;
        self.items.entry(item).or_insert_with(|| {
            let index = *next;
            *next += 1;
            Entry {
                index,
                cancel: false,
                finished: false,
            }
        })
    }

    fn anchor(&self, a: &CursorAnchor) -> Option<(usize, usize)> {
        use CursorAnchor::*;
        let (item, position) = match a {
            UserMessage(p) => (Item::User(p.message_id.clone()), &p.position),
            AgentMessage(p) => (Item::Answer(p.message_id.clone()), &p.position),
            AgentThought(p) => (Item::Thought(p.message_id.clone()), &p.position),
            SessionMessage(p) => (Item::Message(p.message_id.clone()), &p.position),
            ToolCall(p) => (Item::Tool(p.tool_call_id.clone()), &p.position),
            Compaction(p) => (Item::Compaction(p.compaction_id.clone()), &p.position),
            _ => return None,
        };
        let index = self.items.get(&item)?.index;
        match position {
            CursorAnchorPosition::Before => Some((index, index)),
            CursorAnchorPosition::After => Some((index, index + 1)),
            _ => None,
        }
    }

    fn cursor(&mut self, p: &CursorUpdate) {
        if self.invalid.contains(&p.cursor_id) {
            return;
        }
        if let Some(anchor) = &p.anchor {
            let Some((anchor, keep)) = self.anchor(anchor) else {
                self.cursors.remove(&p.cursor_id);
                return;
            };
            let c = self.cursors.entry(p.cursor_id.clone()).or_insert(Cursor {
                anchor,
                keep,
                rewind: false,
            });
            if c.anchor != anchor || c.keep != keep {
                self.cursors.remove(&p.cursor_id);
                return;
            }
        }
        if let Some(c) = self.cursors.get_mut(&p.cursor_id)
            && let Some(caps) = p.capabilities.as_opt_ref()
        {
            c.rewind = caps.is_some_and(|v| v.rewind.is_some());
        }
    }

    fn cut(&mut self, id: &CursorId, live: bool) -> Vec<SessionId> {
        // An unplaceable agent-initiated rewind leaves no provable prefix.
        let armed = live && self.rewinding.as_ref() == Some(id);
        let keep = self.cursors.remove(id).map_or(0, |c| {
            if armed {
                self.rewound.insert(id.clone());
            }
            c.keep
        });
        self.invalid.insert(id.clone());
        self.cursors.retain(|id, c| {
            if c.anchor < keep {
                return true;
            }
            self.invalid.insert(id.clone());
            false
        });
        self.next = self.next.min(keep);
        let mut children = Vec::new();
        self.items.retain(|item, e| {
            if e.index >= keep
                && let Item::Child(child) = item
            {
                children.push(child.clone());
            }
            e.index < keep
        });
        children
    }
}
