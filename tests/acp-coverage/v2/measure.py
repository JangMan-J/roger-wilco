# /// script
# requires-python = ">=3.12"
# dependencies = ["jsonschema==4.26.0"]
# ///
"""List the ACPv2 reference or examine complete, ordered JSONL connections."""
import argparse
from collections import Counter, defaultdict
import json
import subprocess
import sys

from jsonschema import Draft202012Validator

sys.dont_write_bytecode = True
import background
import negotiation
import replay
from catalog import PEER, catalog, routes
from sources import PINS, prepare


ANCHOR = {"client": "#clientToAgent", "agent": "#agentToClient",
          "conductor": "#proxyExchange", "proxy": "#proxyExchange"}
DIRECTION = {"to-donor": "client", "from-donor": "agent"}
INITIALIZE = {"initialize", "proxy/initialize"}
# Proxy chains: a plain message on a conductor link is predecessor traffic. The
# conductor speaks as the Client there, the proxy as the Agent.
PREDECESSOR = {"conductor": "client", "proxy": "agent"}


def role_of(sender, method):
    if sender not in PREDECESSOR or method.startswith("proxy/") or method == "$/cancel_request":
        return sender
    return PREDECESSOR[sender]


class Connection:
    def __init__(self, schema, index, probe):
        self.schema = Draft202012Validator(schema)
        self.routes = routes(schema)
        self.index, self.probe = index, probe
        self.pending = {}
        self.initialized = self.used = self.forwarded = False
        self.rules = [negotiation.Rules(), replay.Rules(), background.Rules(index["state_tags"]["IdleStateUpdate"])]
        self.issues = []
        self.counts = defaultdict(Counter)
        self.updates = Counter()
        self.calls = Counter()

    def issue(self, text):
        self.issues.append({"line": self.line, "rule": text})

    def valid(self, ref, value):
        return self.schema.evolve(schema={"$ref": ref}).is_valid(value)

    def payload(self, sender, kind, method, body):
        # Check raw JSON before SDK deserialization can default or drop bad fields.
        ref = "#/$defs/Error" if kind == "error" else self.routes[sender, kind, method]
        valid = self.valid(ref, body)
        if not valid:
            self.issue(f"schema: {ref} ({sender} {kind} {method})")
        print(json.dumps([sender, kind, method, body]), file=self.probe.stdin, flush=True)
        if not json.loads(self.probe.stdout.readline()):
            self.issue(f"SDK decode: {sender} {kind} {method}")
        return valid

    def frame(self, sender, frame):
        if not self.valid("#rpcEnvelope", frame):
            self.issue("schema: invalid JSON-RPC envelope or request ID")
            return
        rid = frame.get("id")
        origin = self.line
        if "method" in frame:
            kind = "request" if "id" in frame else "notification"
            name = frame["method"]
            method = "_*" if name.startswith("_") else name
            role = role_of(sender, method)
            # Only `proxy/initialize` initializes a conductor link.
            if (role, kind, method) not in self.routes or (role != sender and method == "initialize"):
                self.issue(f"schema: unknown ACPv2 method or wrong {sender} {kind} direction")
                return
            body = params = frame.get("params", {})
            if not self.payload(role, kind, method, body):
                return
            if not self.valid(ANCHOR[role], frame):
                self.issue(f"schema: {ANCHOR[role]} {method}")
                return
            if (method == "elicitation/create" and body.get("mode") in ("form", "url")
                    and "requestId" in body
                    and ("client" if role == sender else "conductor", body["requestId"]) not in self.pending):
                self.issue("elicitation scope does not name a pending Client request")
            if method in INITIALIZE:
                if self.used or any(m in INITIALIZE for m, _, _ in self.pending.values()):
                    self.issue("initialize repeated late or while pending")
                self.forwarded = False
            elif (sender == "proxy" and method == "proxy/successor" and kind == "request"
                  and body["method"] == "initialize"
                  and any(m == "proxy/initialize" for m, _, _ in self.pending.values())):
                self.forwarded = True
            elif not self.initialized and method != "$/cancel_request":
                self.issue("traffic before successful v2 initialization")
            elif kind == "request":
                self.used = True
            if kind == "request":
                if (sender, rid) in self.pending:
                    self.issue("request ID reused while outstanding")
                    return
                self.pending[sender, rid] = method, params, self.line
        else:
            pending = self.pending.pop((PEER[sender], rid), None)
            if pending is None:
                self.issue("response without matching opposite-side request")
                return
            method, params, origin = pending
            role = role_of(sender, method)
            kind = "result" if "result" in frame else "error"
            body = frame[kind]
            if not self.payload(role, kind, method, body):
                return
            if method in INITIALIZE and kind == "result":
                if method == "proxy/initialize" and not self.forwarded:
                    self.issue("proxy did not forward initialization")
                self.initialized = body["protocolVersion"] == 2 and params["protocolVersion"] >= 2
                if not self.initialized:
                    self.issue("did not negotiate ACPv2")
            if kind == "error":
                code, data = body["code"], body.get("data")
                if code == -32022 and (method not in INITIALIZE or data["requested"] != params["protocolVersion"]):
                    self.issue("version error does not match request")
                if code == -32000 and method == "auth/status":
                    self.issue("auth/status required authentication")
                if code == -32002 and method in ("session/status", "session/set_title", "session/resume"):
                    if not isinstance(data, dict) or data.get("sessionId") != params["sessionId"]:
                        self.issue("resource error lacks the requested sessionId")

        if method == "_*":
            return
        self.counts[method][kind] += 1
        self.calls[f"{sender} {kind} {method}"] += 1
        if method == "session/update":
            name = body["update"]["sessionUpdate"]
            self.updates[name if name in self.index["updates"] else "*"] += 1
        # Ordinary role rules also cover predecessor traffic, and learn the
        # negotiated capabilities from `proxy/initialize`.
        seen = "initialize" if method == "proxy/initialize" else method
        if method == "proxy/initialize":
            role = PREDECESSOR[sender]
        if role in ("client", "agent"):
            for rule in self.rules:
                # For replies use the request's line as the start of the observation window.
                for finding in rule.observe(origin, role, seen, kind, body, params):
                    self.issue(finding)
        if method == "proxy/successor" and kind != "error":
            # The outer schema deliberately leaves the wrapped payload open.
            role = "client" if sender == "proxy" else "agent"
            inner = params["method"]
            inner = "_*" if inner.startswith("_") else inner
            if (role, kind, inner) not in self.routes or inner == "$/cancel_request":
                self.issue("invalid successor direction or hop-local cancellation")
            else:
                wrapped = body if kind == "result" else params.get("params")
                if wrapped is None and kind != "result":
                    wrapped = {}
                self.payload(role, kind, inner, wrapped)

    def read(self, stream):
        for self.line, raw in enumerate(stream, 1):
            try:
                event = json.loads(raw, parse_constant=reject_number)
                sender = event.get("sender") or DIRECTION.get(event.get("direction"))
                if sender not in PEER:
                    raise ValueError
                frame = event["frame"]
            except (AttributeError, ValueError, KeyError, TypeError):
                self.issue("expected a sender and a JSON-RPC frame")
                continue
            self.frame(sender, frame)

        for method, _, self.line in self.pending.values():
            self.issue(f"missing response: {method}")
        self.line = None
        if not self.initialized:
            self.issue("no successful ACPv2 negotiation")
        return {"negotiated": self.initialized, "issues": self.issues,
                "methods": dict(self.counts) if self.initialized else {},
                "updates": self.updates if self.initialized else {},
                "directions": self.calls if self.initialized else {}}


def reject_number(_):
    raise ValueError


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--json", action="store_true", help="machine-readable catalog or trace evidence")
    cli.add_argument("files", nargs="*", help="one JSONL connection per file; - for stdin")
    args = cli.parse_args()
    schema, binary = prepare()
    Draft202012Validator.check_schema(schema)
    with subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as sdk:
        index = catalog(schema, json.loads(sdk.stdout.readline()))
        methods = index["methods"]
        forms = {f"{method} {kind}" for method, row in methods.items() for kind in row["forms"]}
        traces = []
        for path in args.files:
            conn = Connection(schema, index, sdk)
            if path == "-":
                traces.append(conn.read(sys.stdin.buffer))
            else:
                with open(path, "rb") as stream:
                    traces.append(conn.read(stream))

    if not traces:
        if args.json:
            print(json.dumps(index, indent=2))
        else:
            print(f"ACPv2 · {len(methods)} methods · {len(forms)} forms · Rust SDK 5.10.0")
            for method, criterion in methods.items():
                kinds = " + ".join(criterion["forms"])
                print(f"{method:30} {kinds:23} {criterion['applies']}")
            print("SDK constraint differences:", ", ".join(index["sdk_constraint_differences"]))
        return 0

    seen = {name for t in traces for name in t["methods"]}
    seen_forms = {f"{name} {kind}" for t in traces for name, counts in t["methods"].items()
                  for kind in counts if kind in ("request", "notification")}
    issues = sum(len(t["issues"]) for t in traces)
    if args.json:
        print(json.dumps({"sources": PINS, "observed": sorted(seen),
                          "unobserved": sorted(methods.keys() - seen),
                          "observed_forms": sorted(seen_forms), "unobserved_forms": sorted(forms - seen_forms),
                          "connections": traces}, indent=2))
    else:
        for i, t in enumerate(traces, 1):
            for finding in t["issues"]:
                print(f"connection {i}:{finding['line'] or 'EOF'}: {finding['rule']}")
        print(f"ACPv2 · {len(seen)}/{len(methods)} methods · {len(seen_forms)}/{len(forms)} forms observed (not passes) · {issues} findings")
        print("Observed:", ", ".join(sorted(seen)) or "none")
    return int(bool(issues))


if __name__ == "__main__":
    sys.exit(main())
