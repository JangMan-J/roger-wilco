//! ACP sign-in over MSP's device-code flow. Only a URL-capable client is
//! offered it: ACP forbids collecting an API key in a form.
use super::{Bridge, Out, Pending, command, error, host, result};
use serde_json::{Value, json};

const METHOD: &str = "device_code";
const REQUIRED: i64 = -32000;

pub(super) fn methods() -> Value {
    json!([{
        "type": "agent",
        "methodId": METHOD,
        "name": "Device sign-in",
        "description": "Open the verification URL and confirm the device code"
    }])
}

/// MSP keeps one flow per host and its completion names none. Order is the only
/// link: an older flow's completion precedes the reply that starts the next.
pub(super) struct Login {
    client: Value,
    elicitation: String,
    /// The outstanding `elicitation/create`, until the client answers it.
    ask: Option<String>,
    /// Host has replied, so a completion now belongs to this flow.
    live: bool,
}

impl Bridge {
    pub(super) fn login(&mut self, id: Value, p: &Value) -> Vec<Out> {
        if p["methodId"] != METHOD {
            return vec![error(id, -32602, "Unknown sign-in method")];
        }
        if self.login.is_some() {
            return vec![error(id, -32600, "Sign-in already pending")];
        }
        self.login = Some(Login {
            client: id.clone(),
            elicitation: command(),
            ask: None,
            live: false,
        });
        self.send(
            id,
            Pending::Login,
            "account/loginStart",
            json!({"type": "deviceCode"}),
        )
    }

    pub(super) fn login_started(&mut self, id: &Value, reply: &Value) -> Vec<Out> {
        let abandoned = self.login.as_ref().is_none_or(|l| l.client != *id);
        if abandoned {
            // Cancelled before the host replied. A newer flow has already replaced it.
            return if self.login.is_none() && reply.get("error").is_none() {
                vec![host("account/loginCancel", json!({}))]
            } else {
                vec![]
            };
        }
        let v = &reply["result"];
        let (Some(url), Some(code)) = (v["verificationUrl"].as_str(), v["userCode"].as_str())
        else {
            let why = reply["error"]["message"].as_str();
            return self.end_login(Err((REQUIRED, why.unwrap_or("Host did not start sign-in"))));
        };
        let login = self.login.as_mut().expect("checked above");
        let key = command();
        login.live = true;
        login.ask = Some(key.clone());
        vec![Out::Client(crate::acp::request(
            json!(key),
            "elicitation/create",
            json!({
                "requestId": id,
                "mode": "url",
                "elicitationId": login.elicitation,
                "url": url,
                "message": format!("Open the sign-in page and confirm the code {code}")
            }),
        ))]
    }

    /// The client's answer to the sign-in page, or `None` if it answers something else.
    pub(super) fn login_reply(&mut self, frame: &Value) -> Option<Vec<Out>> {
        let login = self.login.as_mut()?;
        login.ask.take_if(|ask| frame["id"] == **ask)?;
        // Accepting only opens the page. The host reports when sign-in ends.
        Some(if frame["result"]["action"] == "accept" {
            vec![]
        } else {
            self.abandon_login(REQUIRED, "Sign-in was declined")
        })
    }

    pub(super) fn cancel_login(&mut self, request: &Value) -> Option<Vec<Out>> {
        if self.login.as_ref().is_none_or(|l| l.client != *request) {
            return None;
        }
        Some(self.abandon_login(-32800, "Request cancelled"))
    }

    fn abandon_login(&mut self, code: i64, why: &str) -> Vec<Out> {
        let live = self.login.as_ref().is_some_and(|l| l.live);
        let mut out = self.end_login(Err((code, why)));
        if live {
            out.extend(self.send(
                Value::Null,
                Pending::IgnoreRead,
                "account/loginCancel",
                json!({}),
            ));
        }
        out
    }

    pub(super) fn login_completed(&mut self, p: &Value) -> Vec<Out> {
        if !self.login.as_ref().is_some_and(|l| l.live) {
            return vec![];
        }
        self.end_login(if p["outcome"] == "granted" {
            Ok(())
        } else {
            Err((
                REQUIRED,
                p["message"].as_str().unwrap_or("Sign-in did not complete"),
            ))
        })
    }

    fn end_login(&mut self, outcome: Result<(), (i64, &str)>) -> Vec<Out> {
        let Some(login) = self.login.take() else {
            return vec![];
        };
        let mut out = vec![];
        if let Some(ask) = login.ask {
            // A request-scoped question must be withdrawn before its request ends.
            out.push(Out::Client(crate::acp::cancel(ask)));
        } else if outcome.is_ok() {
            out.push(Out::Client(crate::acp::notification(
                "elicitation/complete",
                json!({"elicitationId": login.elicitation}),
            )));
        }
        out.push(match outcome {
            Ok(()) => result(login.client, json!({})),
            Err((code, why)) => error(login.client, code, why),
        });
        out
    }
}

/// Host logout removes only stored credentials; an environment key stays active.
pub(super) fn logged_out(id: Value, account: &Value) -> Out {
    match account["state"].as_str() {
        Some("loggedOut") => result(id, json!({})),
        _ => error(id, -32603, "Environment credential remains active"),
    }
}
