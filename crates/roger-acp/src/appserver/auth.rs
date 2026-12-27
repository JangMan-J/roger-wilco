//! Request-scoped URL sign-in. Opening the URL does not authenticate anyone.
use super::{Asked, Bridge, Out, auth_update, cancelled, error, quota, result};
use serde_json::{Value, json};

#[derive(Default)]
pub(super) struct Access {
    pub url: bool,
    login: Option<Login>,
}

struct Login {
    client: Value,
    // Unique even if the client reuses an ID after cancelling a pending start.
    key: String,
    native: Option<String>,
    waiting: bool,
}

pub(super) enum Step {
    Start(String),
    Logout(Value),
    Refresh(Value, Outcome),
}

pub(super) enum Outcome {
    SignedIn,
    Denied,
    SignedOut,
}

impl Access {
    pub fn methods(&self) -> Value {
        if !self.url {
            return json!([]);
        }
        json!([
            {"type":"agent","methodId":"chatgpt","name":"Sign in with ChatGPT"},
            {"type":"agent","methodId":"chatgpt_device_code","name":"Sign in with a ChatGPT device code"}
        ])
    }
}

impl Bridge {
    pub(super) fn account_request(&mut self, id: Value, method: &str, p: &Value) -> Vec<Out> {
        if !self.access.url {
            return vec![error(id, -32601, "URL sign-in was not negotiated")];
        }
        if self.access.login.is_some()
            || self
                .asked
                .values()
                .any(|a| matches!(a, Asked::Account(Step::Logout(_) | Step::Refresh(..))))
        {
            return vec![error(id, -32600, "Account change already pending")];
        }
        if method == "auth/logout" {
            return vec![self.ask(
                Asked::Account(Step::Logout(id)),
                "account/logout",
                json!({}),
            )];
        }
        let kind = match p["methodId"].as_str() {
            Some("chatgpt") => "chatgpt",
            Some("chatgpt_device_code") => "chatgptDeviceCode",
            _ => return vec![error(id, -32602, "Unknown sign-in method")],
        };
        let key = uuid::Uuid::now_v7().to_string();
        self.access.login = Some(Login {
            client: id,
            key: key.clone(),
            native: None,
            waiting: false,
        });
        vec![self.ask(
            Asked::Account(Step::Start(key)),
            "account/login/start",
            json!({"type":kind}),
        )]
    }

    fn refresh(&mut self, id: Value, outcome: Outcome) -> Out {
        self.ask(
            Asked::Account(Step::Refresh(id, outcome)),
            "account/read",
            json!({}),
        )
    }

    fn stop_login(&mut self, native: &str) -> Out {
        self.ask(
            Asked::Quiet,
            "account/login/cancel",
            json!({"loginId":native}),
        )
    }

    pub(super) fn account_answer(&mut self, step: Step, frame: &Value) -> Vec<Out> {
        let v = &frame["result"];
        match step {
            Step::Start(key) => {
                let native = v["loginId"].as_str().filter(|s| !s.is_empty());
                let Some(login) = self.access.login.as_mut().filter(|l| l.key == key) else {
                    // Cancellation can overtake the native start reply.
                    return native.map(|id| self.stop_login(id)).into_iter().collect();
                };
                let challenge = match v["type"].as_str() {
                    Some("chatgpt") => v["authUrl"]
                        .as_str()
                        .map(|url| (url, "Open the sign-in page".to_owned())),
                    Some("chatgptDeviceCode") => v["verificationUrl"]
                        .as_str()
                        .zip(v["userCode"].as_str().filter(|s| !s.is_empty()))
                        .map(|(url, code)| {
                            (
                                url,
                                format!("Open the sign-in page and confirm the code {code}"),
                            )
                        }),
                    _ => None,
                };
                login.native = native.map(str::to_owned);
                let Some((url, message)) =
                    challenge.filter(|(url, _)| !url.is_empty() && native.is_some())
                else {
                    return self.decline_login();
                };
                login.waiting = true;
                vec![Out::Client(crate::acp::request(
                    json!(key),
                    "elicitation/create",
                    json!({"mode":"url","requestId":login.client,"elicitationId":key,
                        "url":url,"message":message}),
                ))]
            }
            Step::Logout(id) if !v.is_object() => vec![error(id, -32603, "Sign-out failed")],
            Step::Logout(id) => vec![self.refresh(id, Outcome::SignedOut)],
            Step::Refresh(id, outcome) => {
                let body = if v.is_object() {
                    quota::auth_status(v)
                } else {
                    quota::auth_error(&frame["error"])
                };
                let reply = match outcome {
                    Outcome::Denied => error(id, -32000, "Sign-in was not completed"),
                    Outcome::SignedOut
                        if !matches!(
                            body["state"].as_str(),
                            Some("unauthenticated" | "not_required")
                        ) =>
                    {
                        error(id, -32603, "Could not confirm sign-out")
                    }
                    Outcome::SignedIn if body["state"] != "authenticated" => {
                        error(id, -32000, "Could not confirm sign-in")
                    }
                    _ => result(id, json!({})),
                };
                self.auth = Some(body.clone());
                vec![auth_update(body), reply]
            }
        }
    }

    pub(super) fn login_reply(&mut self, frame: &Value) -> Option<Vec<Out>> {
        let login = self
            .access
            .login
            .as_mut()
            .filter(|l| l.waiting && frame["id"] == l.key)?;
        login.waiting = false;
        Some(if frame["result"]["action"] == "accept" {
            Vec::new()
        } else {
            self.decline_login()
        })
    }

    fn decline_login(&mut self) -> Vec<Out> {
        let Some(login) = self.access.login.take() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(native) = login.native {
            out.push(self.stop_login(&native));
        }
        out.push(self.refresh(login.client, Outcome::Denied));
        out
    }

    pub(super) fn cancel_login(&mut self, id: &Value) -> Option<Vec<Out>> {
        let login = self.access.login.take_if(|l| &l.client == id)?;
        let mut out = Vec::new();
        if login.waiting {
            out.push(Out::Client(crate::acp::cancel(login.key)));
        }
        if let Some(native) = login.native {
            out.push(self.stop_login(&native));
        }
        out.push(cancelled(login.client));
        Some(out)
    }

    pub(super) fn login_completed(&mut self, p: &Value) -> Vec<Out> {
        let Some(login) = self
            .access
            .login
            .take_if(|l| l.native.as_ref().is_some_and(|id| p["loginId"] == *id))
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if login.waiting {
            out.push(Out::Client(crate::acp::cancel(login.key)));
        } else {
            out.push(Out::Client(crate::acp::notification(
                "elicitation/complete",
                json!({"elicitationId":login.key}),
            )));
        }
        let outcome = if p["success"] == true {
            Outcome::SignedIn
        } else {
            Outcome::Denied
        };
        out.push(self.refresh(login.client, outcome));
        out
    }
}
