//! Built inside a private copy of the pinned SDK, not against Roger's dependencies.
use agent_client_protocol::v2::schema::*;
use schemars::schema_for;
use serde_json::Value;
use std::io::{self, BufRead};

fn accepts(sender: &str, kind: &str, method: &str, body: Value) -> bool {
    match (sender, kind, method) {
        (_, "error", _) => serde_json::from_value::<Error>(body).is_ok(),
        (_, "notification", "$/cancel_request") => {
            ProtocolLevelNotification::from_method_and_params(method, &body).is_ok()
        }
        ("client", "request", _) => ClientRequest::from_method_and_params(method, &body).is_ok(),
        ("client", "notification", _) => {
            ClientNotification::from_method_and_params(method, &body).is_ok()
        }
        ("client", "result", _) => ClientResponse::from_method_and_result(method, body).is_ok(),
        ("agent", "request", _) => AgentRequest::from_method_and_params(method, &body).is_ok(),
        ("agent", "notification", _) => {
            AgentNotification::from_method_and_params(method, &body).is_ok()
        }
        ("agent", "result", _) => AgentResponse::from_method_and_result(method, body).is_ok(),
        (_, "request", "proxy/initialize") => {
            serde_json::from_value::<InitializeProxyRequest>(body).is_ok()
        }
        (_, "result", "proxy/initialize") => {
            serde_json::from_value::<InitializeProxyResponse>(body).is_ok()
        }
        (_, "request", "proxy/successor") => {
            serde_json::from_value::<ProxySuccessorRequest>(body).is_ok()
        }
        (_, "result", "proxy/successor") => {
            serde_json::from_value::<ProxySuccessorResponse>(body).is_ok()
        }
        (_, "notification", "proxy/successor") => {
            serde_json::from_value::<ProxySuccessorNotification>(body).is_ok()
        }
        _ => false,
    }
}

fn main() {
    let schema = schema_for!((
        ClientRequest,
        ClientNotification,
        ClientResponse,
        AgentRequest,
        AgentNotification,
        AgentResponse,
        ProxyRequest,
        ProxyNotification,
        ProxyResponse,
        ProtocolLevelNotification,
        RequestId,
        Error,
    ));
    println!("{}", serde_json::to_string(&schema).unwrap());
    for line in io::stdin().lock().lines() {
        let (sender, kind, method, body): (String, String, String, Value) =
            serde_json::from_str(&line.unwrap()).expect("bad probe input");
        println!("{}", accepts(&sender, &kind, &method, body));
    }
}
