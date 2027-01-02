"""python tests/acp_cascade.py <roger-binary>

ACPv2 against a synthetic cascade host. The donor speaks just enough ACP for
the adapter to bootstrap, then serves the loopback language server itself, so
the adapter's socket-table discovery finds a listener the donor owns.
"""
import base64
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BRIDGE = "---\nname: bridge\nmainAgent: true\nexcludeDefaultComponents: true\n---\n"
SCRIPT = {"name": "bridge", "mainAgent": True, "excludeDefaultComponents": True}

CASCADE = "11111111-2222-3333-4444-555555555555"
MISSING = "0a00a000-00a0-4000-8000-000000000000"
# A one-pixel grayscale JPEG. Both paths contain valid image bytes.
JPEG = ("/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAYEBQYFBAYGBQYHBwYIChAKCgkJChQODwwQFxQY"
        "GBcUFhYaHSUfGhsjHBYWICwgIyYnKSopGR8tMC0oMCUoKSj/wAALCAABAAEBAREA/8QAFAAB"
        "AAAAAAAAAAAAAAAAAAAAAv/EABQQAQAAAAAAAAAAAAAAAAAAAAD/2gAIAQEAAD8AD//Z")


def envelope(flags, payload):
    body = json.dumps(payload).encode()
    return bytes([flags]) + struct.pack(">I", len(body)) + body


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        return

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.headers.get("x-antigravity-csrf-token") != os.environ["CASCADE_TOKEN"]:
            self._json(401, {"code": "unauthenticated"})
            return
        method = self.path.rsplit("/", 1)[-1]
        if method == "StartCascade":
            body = json.loads(raw)
            assert body["source"] == "CORTEX_TRAJECTORY_SOURCE_CLI", body
            assert body["workspaceUris"][0].startswith("file://"), body
            self.server.started_bodies.append(body)
            self.server.trajectories[CASCADE] = {
                "trajectoryId": "traj-1",
                "status": "CASCADE_RUN_STATUS_IDLE",
                "createdTime": "2026-12-25T15:00:00Z",
                "workspaces": [{"workspaceFolderAbsoluteUri": body["workspaceUris"][0]}],
                "trajectoryMetadata": {"workspaceUris": body["workspaceUris"]},
            }
            self._record_server()
            self._json(200, {"cascadeId": CASCADE})
        elif method == "SubscribeToMcpServerStates":
            # Connect server stream: one PENDING frame, then READY after the
            # fixture delay (or never, in the timeout scenario).
            self.server.subscribed = True
            scenario = os.environ.get("ACP_SCENARIO")
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            def emit(payload):
                chunk = envelope(0, payload)
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()

            server_name = os.environ["ACP_READY_SERVER"]
            emit({"states": [{"spec": {"serverName": server_name},
                              "status": "MCP_SERVER_STATUS_PENDING"}], "isLoading": True})
            if scenario == "readiness":
                time.sleep(0.4)
                self.server.ready_at = time.monotonic()
                emit({"states": [{"spec": {"serverName": server_name},
                                  "status": "MCP_SERVER_STATUS_READY",
                                  "tools": [{"name": "early"}]}]})
            # Hold the stream open until the first send has been admitted.
            self.server.sent.wait(10)
        elif method == "SendUserCascadeMessage":
            body = json.loads(raw)
            assert body["cascadeId"] == CASCADE, body
            self.server.send_at = time.monotonic()
            if os.environ.get("ACP_READY_RECORD"):
                with open(os.environ["ACP_READY_RECORD"], "w") as out:
                    json.dump({"subscribed": self.server.subscribed,
                               "ready_at": self.server.ready_at,
                               "send_at": self.server.send_at}, out)
            # Every send removes the marketplace section, so the planner prefix
            # stays byte-stable across turns.
            config = body["cascadeConfig"]["plannerConfig"]
            assert config["promptSectionCustomizationConfig"]["removePromptSections"] == [
                "featured_plugins"], body
            self.server.send_bodies.append(body)
            self._record_server()
            if os.environ.get("ACP_SENDS_FILE"):
                with open(os.environ["ACP_SENDS_FILE"], "a") as out:
                    out.write(json.dumps(body["cascadeConfig"]) + "\n")
            # A blocking send is not answered until the reply exists, so a
            # client waiting on it cannot receive a receipt first.
            if body.get("blocking") is True:
                self.server.sent.set()
                self.server.finished.wait(5)
                self._json(200, {})
            else:
                self._json(200, {})
                self.server.sent.set()
        elif method == "HandleCascadeUserInteraction":
            body = json.loads(raw)
            self.server.answers.append(body)
            interaction = body["interaction"]
            assert body["cascadeId"] == CASCADE, body
            assert interaction["trajectoryId"] == "traj-a6", body
            if "permission" in interaction:
                assert interaction["stepIndex"] == (4 if self.server.answered_question.is_set() else 0), body
                assert interaction["permission"] == {
                    "scope": "PERMISSION_SCOPE_ONCE",
                    "allow": os.environ.get("ACP_ELICIT_MODE") != "forward",
                }, body
                self.server.answered_permission.set()
            elif "elicitation" in interaction:
                if interaction["stepIndex"] == 2:
                    assert interaction["elicitation"] == {"action": "accept"}, body
                    self.server.answered_url.set()
                elif os.environ.get("ACP_ELICIT_MODE") != "forward":
                    assert interaction["elicitation"]["action"] == "cancel", body
                else:
                    assert interaction["elicitation"]["action"] == "accept", body
                    assert json.loads(interaction["elicitation"]["contentJson"]) == {"color": "green"}, body
                self.server.answered_elicit.set()
            elif "askQuestion" in interaction:
                assert interaction["stepIndex"] == (3 if self.server.answered_url.is_set() else 2), body
                assert interaction["askQuestion"] == {"cancelled": True}, body
                self.server.answered_question.set()
            else:
                raise AssertionError(body)
            self._json(200, {})
        elif method == "CancelCascadeInvocation":
            body = json.loads(raw)
            assert body["cascadeId"] == CASCADE, body
            self.server.cancelled.set()
            self._json(200, {})
        elif method == "StreamAgentStateUpdates":
            assert raw[:1] == b"\x00", raw[:8]
            self.server.sent.wait(5)
            time.sleep(0.4)
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            if os.environ.get("ACP_SCENARIO") == "interactions":
                self._stream_interactions()
                return
            if os.environ.get("ACP_SCENARIO") == "server-mode":
                # The fixture reuses one ID for both session/new calls. Only one
                # subscriber should consume the shared queue of sends.
                if not self.server.stream_owner.acquire(blocking=False):
                    self.wfile.write(b"0\r\n\r\n")
                    return
                self._stream_server_mode()
                return
            for flags, payload in self.server.frames:
                chunk = envelope(flags, payload)
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.server.finished.set()
        elif method == "RetrieveUserQuotaSummary":
            if self.server.answered_question.is_set():
                self.server.host_has_form.set()
            self._json(200, {"response": {"groups": [{
                "displayName": "Plan",
                "buckets": [{"bucketId": "weekly", "displayName": "Weekly", "remainingFraction": 0.5}],
            }]}})
        elif method == "GetAuthStatus":
            valid = os.environ.get("ACP_AUTH_VALID", "1") == "1"
            self._json(200, {"authResult": {"hasValidAuth": valid}})
        elif method == "GetAllCascadeTrajectories":
            self._json(200, {"trajectorySummaries": dict(self.server.trajectories)})
        elif method == "GetConversationMetadata":
            body = json.loads(raw)
            cid = body.get("conversationId")
            if cid in self.server.trajectories:
                self._json(200, {"metadata": self.server.trajectories[cid]["trajectoryMetadata"]})
            else:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
        elif method == "UpdateConversationAnnotations":
            body = json.loads(raw)
            cid = body["cascadeId"]
            assert body.get("mergeAnnotations") is True, body
            if cid not in self.server.trajectories:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
                return
            ann = self.server.trajectories[cid].setdefault("annotations", {})
            if "title" in body.get("annotations", {}):
                title = body["annotations"]["title"]
                ann["title"] = title
                self.server.titles.append((cid, title))
                if title == "compact seen":
                    self.server.compact_seen.set()
            if "archived" in body.get("annotations", {}):
                ann["archived"] = bool(body["annotations"]["archived"])
            self._record_server()
            self._json(200, {})
        elif method == "DeleteCascadeTrajectory":
            body = json.loads(raw)
            cid = body["cascadeId"]
            self.server.deleted.append(cid)
            self.server.trajectories.pop(cid, None)
            self._record_server()
            self._json(200, {})
        elif method == "LoadTrajectory":
            body = json.loads(raw)
            cid = body["cascadeId"]
            if cid in self.server.trajectories:
                self._json(200, {})
            else:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
        elif method == "JetboxDeleteSummary":
            body = json.loads(raw)
            self.server.summary_deleted.append(body["cascadeId"])
            self._record_server()
            self._json(200, {})
        elif method == "RefreshMcpServers":
            self.server.refreshes += 1
            self._record_server()
            self._json(200, {})
        elif method == "GetAgentScripts":
            scripts = []
            agents_dir = os.path.join(os.environ.get("HOME", ""), ".gemini", "config", "agents")
            if getattr(self.server, "hide_bridge", False):
                self.server.hide_bridge = False
                scripts.append({"name": "default"})
            elif (script := Path(agents_dir) / "bridge.md").is_file() and script.read_text() == BRIDGE:
                scripts.append(SCRIPT)
            self._json(200, {"agentScripts": scripts})
        elif method == "GetCascadeModelConfigData":
            if os.environ.get("ACP_SCENARIO") != "server-mode":
                self._json(404, {"code": "unimplemented"})
                return
            self._json(200, {
                "clientModelConfigs": [
                    {
                        "label": "Gemini Neon (High)",
                        "modelId": "gemini-4-neon-high",
                        "modelOrAlias": {"model": "M_NEON_HIGH"},
                    },
                    {
                        "label": "Gemini Helium (Low)",
                        "modelId": "gemini-helium-low",
                        "modelOrAlias": {"model": "M_HELIUM_LOW"},
                    },
                    {
                        "label": "Gemini Helium (High)",
                        "modelId": "gemini-helium-high",
                        "modelOrAlias": {"model": "M_HELIUM_HIGH"},
                    },
                ],
                "defaultOverrideModelConfig": {"modelOrAlias": {"model": "M_NEON_HIGH"}},
            })
        elif method == "GetCascadeTrajectorySteps":
            body = json.loads(raw)
            cid = body["cascadeId"]
            self._json(200, {"steps": self.server.steps.get(cid, [])})
        elif method == "CancelCascadeSteps":
            body = json.loads(raw)
            self.server.cancelled_steps.append((body["cascadeId"], body["stepIndices"]))
            self.server.step_cancel_event.set()
            self._record_server()
            self._json(200, {})
        elif method == "CloseTerminal":
            body = json.loads(raw)
            self.server.closed_terminals.append((body["terminalId"], body.get("force")))
            self._record_server()
            self._json(200, {})
        elif method == "ForkConversation":
            body = json.loads(raw)
            src = body["sourceCascadeId"]
            if src not in self.server.trajectories:
                self._json(404, {"code": "not_found"})
                return
            child_id = "22222222-3333-4444-5555-666666666666"
            self.server.forked.append(body)
            self.server.trajectories[child_id] = dict(self.server.trajectories[src])
            self._record_server()
            self._json(200, {"newCascadeId": child_id})
        elif method == "RevertToCascadeStep":
            body = json.loads(raw)
            self.server.reverted.append(body)
            self._record_server()
            self._json(200, {})
        else:
            self._json(404, {"code": "unimplemented"})

    def _stream_interactions(self):
        def emit(payload):
            chunk = envelope(0, payload)
            self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
            self.wfile.flush()

        def frame(status, quiet, steps):
            return {"update": {"status": status, "fullyIdle": quiet, "trajectoryId": "traj-a6",
                               "mainTrajectoryUpdate": {"stepsUpdate": {"steps": steps}}}}

        write = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_WAITING",
                 "metadata": {"toolCall": {"id": "call_write", "name": "write_file"}},
                 "generic": {"args": {"Path": "/work/marker"}},
                 "requestedInteraction": {"permission": {"resource": {"action": "write_file", "target": "/work/marker"}}}}
        emit(frame("CASCADE_RUN_STATUS_RUNNING", False, [write]))
        assert self.server.answered_permission.wait(5), "missing permission decision"
        write.pop("requestedInteraction")
        write["status"] = "CORTEX_STEP_STATUS_DONE"
        park_elicit = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_WAITING",
                       "metadata": {"toolCall": {"id": "call_e", "name": "call_mcp_tool"}},
                       "generic": {"args": {"ServerName": "a6_fixture"}},
                       "requestedInteraction": {"elicitation": {
                           "mode": "form", "message": "A6 which color?",
                           "requestedSchemaJson": "{\"type\":\"object\",\"properties\":{\"color\":{\"type\":\"string\"}}}"}}}
        done_elicit = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_DONE",
                       "metadata": {"toolCall": {"id": "call_e", "name": "call_mcp_tool"}},
                       "generic": {"output": "green"}}
        park_question = {"type": "CORTEX_STEP_TYPE_ASK_QUESTION", "status": "CORTEX_STEP_STATUS_WAITING",
                         "metadata": {"toolCall": {"id": "call_q", "name": "ask_question"}},
                         "requestedInteraction": {"askQuestion": {"questions": [
                             {"question": "Color?", "options": [{"id": "r", "text": "Red"}]},
                             {"question": "Others?", "isMultiSelect": True,
                              "options": [{"id": "b", "text": "Blue"}, {"id": "g", "text": "Green"}]}]}}}
        emit(frame("CASCADE_RUN_STATUS_RUNNING", False, [write, park_elicit]))
        assert self.server.answered_elicit.wait(5), "elicitation was never answered"
        steps = [write, done_elicit]
        if os.environ.get("ACP_ELICIT_MODE") == "forward":
            url = {"type": "CORTEX_STEP_TYPE_MCP_TOOL", "status": "CORTEX_STEP_STATUS_WAITING",
                   "metadata": {"toolCall": {"id": "call_url", "name": "call_mcp_tool"}},
                   "requestedInteraction": {"elicitation": {
                       "mode": "url", "message": "Choose color", "url": "https://example.invalid/color"}},
                   "mcpTool": {"serverName": "color"}}
            steps.append(url)
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
            assert self.server.answered_url.wait(5)
            url.pop("requestedInteraction")
            url["status"] = "CORTEX_STEP_STATUS_RUNNING"
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
            url["status"] = "CORTEX_STEP_STATUS_DONE"
            url["mcpTool"]["resultString"] = "green"
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
        steps.append(park_question)
        emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
        assert self.server.answered_question.wait(5), "missing question response"
        assert self.server.cancelled.wait(5), "question cancel did not stop the invocation"
        self.server.sent.clear()
        park_question.pop("requestedInteraction")
        park_question["status"] = "CORTEX_STEP_STATUS_CANCELED"
        emit(frame("CASCADE_RUN_STATUS_IDLE", True, steps))
        if os.environ.get("ACP_ELICIT_MODE") == "forward":
            # A background task requests its own decision after the host
            # received (but has not answered) the question.
            assert self.server.host_has_form.wait(5)
            self.server.answered_permission.clear()
            background = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_WAITING",
                    "metadata": {"toolCall": {"id": "call_wake", "name": "write_file"}},
                    "requestedInteraction": {"permission": {"resource": {"action": "write_file"}}}}
            steps.append(background)
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps))
            answered = self.server.answered_permission.wait(4)
            assert not self.server.sent.is_set(), "unexpected continuation"
            background.pop("requestedInteraction")
            background["status"] = "CORTEX_STEP_STATUS_ERROR" if answered else "CORTEX_STEP_STATUS_DONE"
            emit(frame("CASCADE_RUN_STATUS_IDLE", True, steps))
            assert answered, "waiting for a host answer blocked the next donor call"
            assert self.server.sent.wait(6), "accepted answer did not resume"
            assert len(self.server.send_bodies) == 2
            again = self.server.send_bodies[-1]
            assert again["items"] == [{"text": "You asked:\nColor?\nMy answer: Red\nOthers?\nMy answer: Blue, Green\n"}], again
            echo = {"type": "CORTEX_STEP_TYPE_USER_INPUT",
                    "userInput": {"clientMessageId": again["clientMessageId"], "items": again["items"]}}
            emit(frame("CASCADE_RUN_STATUS_RUNNING", False, steps + [echo]))
            emit(frame("CASCADE_RUN_STATUS_IDLE", True, []))
        self.wfile.write(b"0\r\n\r\n")
        self.server.finished.set()

    def _record_server(self):
        out_path = os.environ.get("ACP_SERVER_RECORD")
        if not out_path:
            return
        mcp_cfg = os.path.join(os.environ.get("HOME", ""), ".gemini", "config", "mcp_config.json")
        mcp_servers = json.load(open(mcp_cfg)).get("mcpServers", {}) if os.path.isfile(mcp_cfg) else {}
        with open(out_path, "w") as out:
            json.dump({
                "started": self.server.started_bodies,
                "sends": self.server.send_bodies,
                "refreshes": self.server.refreshes,
                "mcp_servers": mcp_servers,
                "deleted": self.server.deleted,
                "summary_deleted": self.server.summary_deleted,
                "cancelled_steps": self.server.cancelled_steps,
                "forked": self.server.forked,
                "reverted": self.server.reverted,
            }, out)

    def _stream_server_mode(self):
        def emit(payload):
            chunk = envelope(0, payload)
            self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
            self.wfile.flush()

        def echo_of(body, index):
            return {"type": "CORTEX_STEP_TYPE_USER_INPUT", "status": "CORTEX_STEP_STATUS_DONE",
                    "userInput": {"clientMessageId": body["clientMessageId"], "items": [
                        i for i in body["items"] if "text" in i]}}

        def generated(call_id, path):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(base64.b64decode(JPEG))
            return {
                "type": "CORTEX_STEP_TYPE_GENERATE_IMAGE", "status": "CORTEX_STEP_STATUS_DONE",
                "metadata": {"toolCall": {"id": call_id, "name": "generate_image",
                                          "argumentsJson": json.dumps({"ImageName": "name", "Prompt": "gray"})}},
                "generateImage": {"prompt": "gray", "imageName": "name", "aspectRatio": "1:1",
                                  "modelName": "fixture-image-model",
                                  "generatedMedia": {"mimeType": "image/jpeg", "inlineData": "", "uri": path.as_uri()}},
            }

        answered = {
            "type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "plannerResponse": {"messageId": "retained", "thinking": "pondering...", "response": "SERVER_MODE_OK"},
            # Counts are strings; input excludes the cache and output includes thinking.
            "metadata": {"modelUsage": {"model": "M_HELIUM_LOW", "inputTokens": "4000", "cacheReadTokens": "1000",
                                        "outputTokens": "50", "thinkingOutputTokens": "20",
                                        "responseOutputTokens": "30"}},
        }
        while True:
            if not self.server.sent.wait(5):
                break
            self.server.sent.clear()
            last = self.server.send_bodies[-1]
            said = last["items"][0].get("text")
            if said == "next":
                # A new subscription replays old steps; they are not this prompt's usage.
                planner = {"type": "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "status": "CORTEX_STEP_STATUS_DONE",
                           "plannerResponse": {"response": "NEXT_OK"},
                           "metadata": {"modelUsage": {"model": "M_HELIUM_LOW", "inputTokens": "7",
                                                       "outputTokens": "3"}}}
                brain = Path(os.environ["HOME"]) / ".gemini/antigravity-cli/brain" / CASCADE
                outside = Path(os.environ["ACP_SERVER_RECORD"]).parent
                steps = [answered, echo_of(last, 8), generated("art", brain / "name.jpg"),
                         generated("outside", outside / "name.jpg"), planner]
                emit({"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "mainTrajectoryUpdate": {"stepsUpdate": {
                    "indices": [2, 8, 9, 10, 11], "steps": steps}}}})
                emit({"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True}})
                continue
            if said == "hold":
                self.server.cancelled.clear()
                emit({"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "mainTrajectoryUpdate": {"stepsUpdate": {
                    "indices": [20], "steps": [echo_of(last, 20)]}}}})
                assert self.server.cancelled.wait(5), "held work was never cancelled"
                emit({"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True}})
                continue
            is_compact = any(
                item.get("item", {}).get("slashCommand", {}).get("info", {}).get("name") == "compact"
                for item in last.get("items", [])
            )
            if is_compact:
                emit({"update": {
                    "status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "activeHook": {"hookName": "context_summary"},
                    "contextWindowUsage": {"estimatedTokensUsed": 1800, "estimatedAfterCompaction": True},
                    "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [12, 13], "steps": [echo_of(last, 12), {
                        "type": "CORTEX_STEP_TYPE_CHECKPOINT",
                        "status": "CORTEX_STEP_STATUS_RUNNING",
                    }]}},
                }})
                assert self.server.compact_seen.wait(5), "client never saw the compaction start"
                emit({"update": {
                    "status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                    "contextWindowUsage": {"estimatedTokensUsed": 1800, "estimatedAfterCompaction": True},
                    "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [13], "steps": [{
                        "type": "CORTEX_STEP_TYPE_CHECKPOINT",
                        "status": "CORTEX_STEP_STATUS_DONE",
                        "checkpoint": {
                            "sessionSummary": "Compacted summary witness",
                            "includedStepIndexStart": 0,
                            "includedStepIndexEnd": 3,
                        },
                        "metadata": {"modelUsage": {"inputTokens": 4200, "cacheReadTokens": 800, "responseOutputTokens": 220}},
                    }]}},
                }})
                continue
            cid = last["clientMessageId"]
            user_step = {"type": "CORTEX_STEP_TYPE_USER_INPUT",
                         "userInput": {"clientMessageId": cid, "items": [{"text": "go"}]}}
            tool_running = {
                "type": "CORTEX_STEP_TYPE_MCP_TOOL",
                "status": "CORTEX_STEP_STATUS_RUNNING",
                "metadata": {"toolCall": {"id": "call_live", "name": "call_mcp_tool",
                                          "argumentsJson": "{\"ServerName\":\"pi\",\"ToolName\":\"read\"}"}},
                "mcpTool": {"serverName": "pi"},
            }
            sibling = dict(tool_running, status="CORTEX_STEP_STATUS_QUEUED", mcpTool=tool_running["mcpTool"].copy(),
                           metadata={"toolCall": dict(tool_running["metadata"]["toolCall"], id="call_race")})
            emit({"update": {
                "status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                "contextWindowUsage": {"estimatedTokensUsed": 5000},
                "mainTrajectoryUpdate": {"stepsUpdate": {
                    "indices": [0, 7, 1], "steps": [user_step, sibling, tool_running]}},
            }})
            for done in (1, 1, 2):
                tool_running["mcpTool"].update(progress=done, progressTotal=3, progressMessage="reading")
                emit({"update": {
                    "status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [1], "steps": [tool_running]}},
                }})
            assert self.server.step_cancel_event.wait(5), "tool_call/cancel never reached donor"
            tool_done = dict(tool_running)
            tool_done["status"] = "CORTEX_STEP_STATUS_CANCELED"
            planner = answered
            # A stale quiet frame can race the insertion's own user echo.
            assert self.server.sent.wait(5), "missing steering submission"
            self.server.sent.clear()
            inserted = self.server.send_bodies[-1]
            assert inserted["items"] == [{"text": "steer"}], inserted
            emit({"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True}})
            echo = {"type": "CORTEX_STEP_TYPE_USER_INPUT",
                    "userInput": {"clientMessageId": inserted["clientMessageId"], "items": inserted["items"]}}
            emit({"update": {"status": "CASCADE_RUN_STATUS_RUNNING",
                             "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [3], "steps": [echo]}}}})
            # The pre-invocation check alone does not imply compaction.
            emit({"update": {
                "status": "CASCADE_RUN_STATUS_RUNNING",
                "activeHook": {"hookName": "context_summary"},
                "contextWindowUsage": {"estimatedTokensUsed": 5300},
                "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [1], "steps": [tool_running]}},
            }})
            # Cancelled and failed checkpoints can be repeated. The last one
            # disappears before a terminal step; settle it at the turn boundary.
            for idx, status in [(4, "CANCELED"), (4, "CANCELED"), (5, "ERROR"), (6, "RUNNING")]:
                emit({"update": {
                    "status": "CASCADE_RUN_STATUS_RUNNING",
                    "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [idx], "steps": [{
                        "type": "CORTEX_STEP_TYPE_CHECKPOINT", "status": "CORTEX_STEP_STATUS_" + status,
                    }]}},
                }})
            self.server.step_cancel_event.clear()
            sibling["status"] = "CORTEX_STEP_STATUS_RUNNING"
            emit({"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "mainTrajectoryUpdate": {
                "stepsUpdate": {"indices": [1, 7], "steps": [tool_done, sibling]}}}})
            assert self.server.step_cancel_event.wait(5), "sibling did not receive its own cancel"
            # Native acceptance can race a result already on its way.
            sibling["status"] = "CORTEX_STEP_STATUS_DONE"
            sibling["mcpTool"]["resultString"] = "Two"
            self.server.steps[CASCADE] = [user_step, tool_done, planner]
            emit({"update": {
                "status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [7, 2], "steps": [sibling, planner]}},
            }})
            # The same step patched again is the same model call.
            emit({"update": {
                "status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [2], "steps": [planner]}},
            }})
            emit({"update": {
                "status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                "mainTrajectoryUpdate": {"stepsUpdate": {"steps": []}},
            }})
        self.wfile.write(b"0\r\n\r\n")
        self.server.finished.set()

    def _json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


FRAMES = [
    (0, {"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": []}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": [
                        {"plannerResponse": {"response": "A1_NATIVE"}}]}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": [
                        {"plannerResponse": {"response": "A1_NATIVE_OK"}}]}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": []}}}}),
    (2, {}),
]


def serve():
    """Donor entry: answer the adapter's ACP bootstrap (or daemon file in server-mode), then serve Connect."""
    scenario = os.environ.get("ACP_SCENARIO", "")
    token = "daemon-token-4242" if scenario == "server-mode" else os.environ["ANTIGRAVITY_SERVER_CSRF_TOKEN"]
    os.environ["CASCADE_TOKEN"] = token
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler, bind_and_activate=False)
    server.socket = sock
    server.sent = threading.Event()
    server.finished = threading.Event()
    server.stream_owner = threading.Lock()
    server.step_cancel_event = threading.Event()
    server.answers = []
    server.answered_permission = threading.Event()
    server.answered_elicit = threading.Event()
    server.answered_url = threading.Event()
    server.answered_question = threading.Event()
    server.host_has_form = threading.Event()
    server.cancelled = threading.Event()
    server.compact_seen = threading.Event()
    server.subscribed = False
    server.ready_at = None
    server.send_at = None
    server.trajectories = {}
    server.titles = []
    server.deleted = []
    server.summary_deleted = []
    server.refreshes = 0
    server.started_bodies = []
    server.hide_bridge = "ACP_CHECK_BRIDGE" in os.environ
    server.send_bodies = []
    server.steps = {}
    server.cancelled_steps = []
    server.closed_terminals = []
    server.forked = []
    server.reverted = []
    server.frames = FRAMES
    server.server_bind = lambda: None
    # A late listener simulates a session worker that binds its Connect port
    # a moment after it answers the bootstrap session.
    listener_delay = int(os.environ.get("ACP_LISTENER_DELAY_MS", "0"))
    if not listener_delay:
        server.server_activate()
    threading.Thread(target=server.serve_forever, daemon=True).start()

    if scenario == "server-mode":
        daemon_dir = os.path.join(os.environ["HOME"], ".gemini", "antigravity-cli", "daemon")
        assert os.path.isdir(daemon_dir), daemon_dir
        tmp_info = os.path.join(daemon_dir, "cli-server.json.tmp")
        final_info = os.path.join(daemon_dir, "cli-server.json")
        with open(tmp_info, "w") as out:
            json.dump({"schemaVersion": 1, "protocolVersion": 1, "pid": os.getpid(),
                       "port": port, "csrfToken": token, "version": "1.6.4", "mode": "local"}, out)
        os.replace(tmp_info, final_info)
        for line in sys.stdin:
            raise AssertionError(f"server-mode donor must never receive ACP bootstrap on stdin: {line}")
        server.shutdown()
        return

    def emit(frame):
        sys.stdout.write(json.dumps(frame) + "\n")
        sys.stdout.flush()

    def record(name, value):
        if os.environ.get("ACP_BOOTSTRAP_RECORD"):
            with open(os.environ["ACP_BOOTSTRAP_RECORD"], "a") as out:
                out.write(json.dumps({"kind": name, "at": time.monotonic(), "value": value}) + "\n")

    for line in sys.stdin:
        frame = json.loads(line)
        if scenario == "silent":
            # Never answers the bootstrap: the adapter must give up on its own.
            continue
        if frame.get("method") == "initialize":
            record("donor_initialize", None)
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": 1}})
        elif frame.get("method") == "session/new":
            if scenario == "bootstrap-unauth":
                emit({"jsonrpc": "2.0", "id": frame["id"], "error": {
                    "code": -32000, "message": "Authentication required"}})
                return
            # The worker reads the registry once, here.
            registry = None
            if "--data-dir" in sys.argv:
                registry = os.path.join(sys.argv[sys.argv.index("--data-dir") + 1], "config", "mcp_config.json")
            record("donor_session_new", json.load(open(registry))["mcpServers"] if registry else None)
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "bootstrap"}})
            if listener_delay:
                time.sleep(listener_delay / 1000)
                server.server_activate()
            break
    for line in sys.stdin:
        pass
    server.shutdown()


def drive(binary):
    # The donor is a separate process; it records each planner config here.
    sends_path = os.environ["ACP_SENDS_FILE"] = os.path.join(
        tempfile.gettempdir(), "acp-cascade-sends-%d" % os.getpid())
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def read_until(match):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if match(frame):
                return frame

    init = read_until(lambda f: f.get("id") == 1) if False else None
    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
    init = read_until(lambda f: f.get("id") == 1 and "method" not in f)
    assert init["result"]["protocolVersion"] == 2, init
    # Without a managed profile there is nowhere to merge declarations.
    assert "_meta" not in init["result"]["capabilities"], init

    call(2, "session/new", cwd="/work", mcpServers=[])
    created = read_until(lambda f: f.get("id") == 2 and "method" not in f)
    assert created["result"]["sessionId"] == CASCADE, created

    started = time.monotonic()
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="c1",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    receipt = read_until(lambda f: f.get("id") == 3 and "method" not in f)
    assert time.monotonic() - started < 0.25, "prompt receipt waited for the reply"
    assert receipt["result"]["messageId"], receipt
    text, settled = "", None
    while settled is None:
        frame = read_until(lambda _f: True)
        update = frame.get("params", {}).get("update", {})
        if update.get("sessionUpdate") == "agent_message_chunk":
            text += update["content"]["text"]
        if update.get("stopReason"):
            settled = update
    assert text == "A1_NATIVE_OK", text
    assert settled["state"] == os.environ["ACP_STOP_STATE"], settled

    call(4, "quota/status")
    quota = read_until(lambda f: f.get("id") == 4 and "method" not in f)
    assert quota["result"]["pools"][0]["meters"][0]["usedPercent"] == 50, quota

    # A session created with a model sends the same removal with planModel beside
    # it; the session model overrides any per-prompt model.
    call(5, "session/new", cwd="/work", mcpServers=[], model="session-model")
    created = read_until(lambda f: f.get("id") == 5 and "method" not in f)
    assert created["result"]["sessionId"] == CASCADE, created
    call(6, "session/prompt", sessionId=CASCADE, idempotencyKey="c2",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    read_until(lambda f: f.get("id") == 6 and "method" not in f)
    call(7, "session/close", sessionId=CASCADE)
    read_until(lambda f: f.get("id") == 7 and "method" not in f)

    child.kill()
    with open(sends_path) as recorded:
        sends = [json.loads(line) for line in recorded]
    os.unlink(sends_path)
    removal = {"promptSectionCustomizationConfig": {"removePromptSections": ["featured_plugins"]}}
    assert sends[0] == {"plannerConfig": removal}, sends
    assert sends[1] == {"plannerConfig": {**removal, "planModel": "session-model"}}, sends
    drive_lifecycle(binary)
    drive_auth_signed_out(binary)
    print("ok")


def drive_interactions(binary):
    """Local approval and forwarded forms are independent decisions on a catalog open."""
    text_mode = os.environ.get("ACP_ELICIT_MODE") != "forward"
    root = tempfile.TemporaryDirectory()
    config = os.path.join(root.name, "targets.json")
    # Exercise a launcher alias with a configured denial.
    launcher = binary
    if not text_mode and os.name == "posix":
        launcher = os.path.join(root.name, "alias")
        os.symlink(os.path.abspath(binary), launcher)
    with open(config, "w") as f:
        json.dump({"targets": [{
            "id": "fixture", "harness_label": "Fixture", "transport": "local", "acp_version": 2,
            "command": launcher, "args": ["acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
            "permission_policy": "allow" if text_mode else "deny", "unlisted_models": True,
            "elicitation": "text" if text_mode else "forward",
        }]}, f)
    child = subprocess.Popen(
        [binary, "acp", "open", "--config", config, "fixture/session-model"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        env={**os.environ, "XDG_STATE_HOME": root.name},
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def read_until(match):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if match(frame):
                return frame

    caps = {"elicitation": {"form": {}, "url": {}}}
    if not text_mode:
        caps["_meta"] = {"roger.toolPolicy": {"deny": []}, "roger.requestPermissions": False}
    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities=caps)
    read_until(lambda f: f.get("id") == 1 and "method" not in f)
    call(2, "session/new", cwd="/work", mcpServers=[])
    read_until(lambda f: f.get("id") == 2 and "method" not in f)
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="a6",
         prompt=[{"type": "text", "text": "ask the fixture"}])
    read_until(lambda f: f.get("id") == 3 and "method" not in f)

    text, stops, completed, elicited = "", [], [], []
    url_id, url_done = None, False
    while len(stops) < (1 if text_mode else 2):
        line = child.stdout.readline()
        assert line, "adapter closed before settle"
        frame = json.loads(line)
        assert frame.get("method") != "session/request_permission", frame
        assert frame.get("method"), "unexpected prompt receipt for a form answer"
        if frame.get("method") == "elicitation/create":
            assert not text_mode, "text mode still forwarded a form"
            if frame["params"]["mode"] == "url":
                url_id = frame["params"]["elicitationId"]
                child.stdin.write(json.dumps({"jsonrpc": "2.0", "id": frame["id"],
                                              "result": {"action": "accept"}}) + "\n")
                child.stdin.flush()
                continue
            elicited.append(frame["params"]["message"])
            assert frame["params"]["mode"] == "form", frame
            props = frame["params"]["requestedSchema"]["properties"]
            if "color" in props:
                content = {"color": "green"}
            else:
                assert props["q0"]["oneOf"] == [{"const": "r", "title": "Red"}], props
                assert props["q1"]["items"]["anyOf"][1] == {"const": "g", "title": "Green"}, props
                assert stops == ["end_turn"], "asked before the donor stopped"
                assert frame["params"]["toolCallId"] == "call_q", frame
                # Hold the form unanswered. The donor and session are free.
                call(4, "session/status", sessionId=CASCADE)
                status = read_until(lambda f: f.get("id") == 4)
                assert status["result"]["state"]["state"] == os.environ["ACP_STOP_STATE"], status
                call(5, "quota/status")
                background = read_until(lambda f: f.get("params", {}).get("update", {}).get("toolCallId") == "call_wake"
                                  and f["params"]["update"].get("status") in ("completed", "failed"))
                assert background["params"]["update"]["status"] == "failed", "unanswered form blocked a donor approval"
                content = {"q0": "r", "q1": ["b", "g"]}
            assert frame["params"]["sessionId"] == CASCADE, frame
            child.stdin.write(json.dumps({"jsonrpc": "2.0", "id": frame["id"], "result": {
                "action": "accept", "content": content}}) + "\n")
            child.stdin.flush()
            continue
        if frame.get("method") == "elicitation/complete":
            assert url_done, "announced URL completion at consent"
            completed.append(frame["params"]["elicitationId"])
            continue
        update = frame.get("params", {}).get("update", {})
        if update.get("toolCallId") == "call_url" and update.get("status") == "completed":
            url_done = True
        if update.get("sessionUpdate") == "agent_message_chunk":
            text += update["content"]["text"]
        if update.get("stopReason"):
            stops.append(update["stopReason"])
    assert stops == (["cancelled"] if text_mode else ["end_turn", "end_turn"]), stops
    if text_mode:
        assert not elicited and not completed
        assert "A6 which color?" in text and "color" in text, text
        assert "Color?\n- Red\nOthers?\n- Blue\n- Green" in text, text
    else:
        assert elicited == ["A6 which color?", "Color?\nOthers?"] and completed == [url_id], (elicited, completed)
    child.stdin.close()
    child.wait(timeout=8)
    root.cleanup()
    print("ok")


def drive_readiness(binary, scenario):
    """The first send waits for registry servers to be READY, within a bound."""
    root = tempfile.mkdtemp(prefix="acp-cascade-ready-")
    profile_dir = os.path.join(root, "profile")
    registry = os.path.join(root, "registry.json")
    server_name = "slow_marker"
    with open(registry, "w") as out:
        json.dump({"mcpServers": {} if scenario == "readiness-empty" else
                   {server_name: {"command": "/bin/false"}}}, out)
    wait_ms = {"readiness": "5000", "readiness-timeout": "400", "readiness-empty": "5000"}[scenario]
    os.environ["ACP_READY_SERVER"] = server_name
    os.environ["ACP_READY_RECORD"] = os.path.join(root, "donor.json")
    command = [binary, "acp", "cascade", "--profile-dir", profile_dir, "--profile-flag", "--data-dir",
               "--mcp-config", registry, "--mcp-ready-wait-ms", wait_ms, "--",
               sys.executable, "-I", __file__, "--donor"]
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def read_until(match):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if match(frame):
                return frame

    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
    read_until(lambda f: f.get("id") == 1 and "method" not in f)
    call(2, "session/new", cwd="/work", mcpServers=[])
    read_until(lambda f: f.get("id") == 2 and "method" not in f)
    started = time.monotonic()
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="r1",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    read_until(lambda f: f.get("id") == 3 and "method" not in f)
    elapsed = time.monotonic() - started
    child.kill()
    # The donor is a separate process; it records what it saw to a side file.
    with open(os.path.join(root, "donor.json")) as recorded:
        seen = json.load(recorded)
    if scenario == "readiness":
        assert seen["subscribed"], seen
        assert seen["ready_at"] is not None and seen["ready_at"] <= seen["send_at"], (seen, elapsed)
        assert elapsed >= 0.4, elapsed
    elif scenario == "readiness-timeout":
        assert seen["subscribed"], seen
        assert seen["ready_at"] is None, seen
        assert elapsed >= 0.4, elapsed
    else:
        assert not seen["subscribed"], seen
        assert seen["send_at"] is not None, seen
    shutil.rmtree(root, ignore_errors=True)
    print("ok")


def drive_declared(binary, scenario):
    """Client-declared servers are merged before the donor's one registry read."""
    root = tempfile.mkdtemp(prefix="acp-cascade-declared-")
    profile_dir = os.path.join(root, "profile")
    registry = os.path.join(root, "registry.json")
    with open(registry, "w") as out:
        json.dump({"mcpServers": {"docs": {"url": "http://127.0.0.1:9/profile"}}}, out)
    record = os.path.join(root, "bootstrap.jsonl")
    command = [binary, "acp", "cascade", "--profile-dir", profile_dir, "--profile-flag", "--data-dir",
               "--mcp-config", registry]
    if scenario == "silent":
        command += ["--bootstrap-timeout-ms", "300"]
    command += ["--", sys.executable, "-I", __file__, "--donor"]
    env = {"ACP_BOOTSTRAP_RECORD": record}
    if scenario == "listener-delay":
        env["ACP_LISTENER_DELAY_MS"] = "400"
    if scenario == "silent":
        env["ACP_SCENARIO"] = "silent"
    sent = time.monotonic()
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                             env={**os.environ, **env})

    def call(i, method, params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def reply(i):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if "method" not in frame and frame.get("id") == i:
                return frame

    servers = [
        {"type": "stdio", "name": "notes", "command": "notes", "args": ["serve"], "env": {"N": "1"}},
        {"type": "http", "name": "web", "url": "http://127.0.0.1:10/mcp"},
        {"type": "http", "name": "docs", "url": "http://127.0.0.1:11/client"},
        {"type": "http", "name": "headed", "url": "http://127.0.0.1:12/mcp",
         "headers": [{"name": "Authorization", "value": "Bearer x"}]},
        {"type": "acp", "name": "acpish"},
    ]
    try:
        call(1, "initialize", {"protocolVersion": 2, "info": {"name": "probe", "version": "1"},
                               "capabilities": {}})
        init = reply(1)
        assert init["result"]["capabilities"]["_meta"] == {"roger": {"nativeMcpProfile": True}}, init
        started = time.monotonic()
        call(2, "session/new", {"cwd": "/work", "mcpServers": servers})
        created = reply(2)
        elapsed = time.monotonic() - started
        if scenario == "silent":
            assert "error" in created and "no initialize reply" in created["error"]["message"], created
            assert elapsed < 5, elapsed
        else:
            assert "result" in created, created
        if scenario == "declared":
            call(3, "session/new", {"cwd": "/work", "mcpServers": [
                {"type": "http", "name": "late", "url": "http://127.0.0.1:13/mcp"}]})
            later = reply(3)
            assert later["error"]["code"] == -32602, later
        if scenario == "listener-delay":
            assert elapsed >= 0.4, elapsed
    finally:
        try:
            child.stdin.close()
        except OSError:
            pass
        child.wait(timeout=30)
    if scenario == "silent":
        print("ok")
        return
    with open(record) as logged:
        events = [json.loads(line) for line in logged]
    assert [e["kind"] for e in events] == ["donor_initialize", "donor_session_new"], events
    # The donor's bootstrap came after the client's first session/new.
    assert events[0]["at"] >= sent, events
    read = events[1]["value"]
    if scenario == "declared":
        assert read["docs"] == {"url": "http://127.0.0.1:9/profile"}, read  # profile wins
        assert read["notes"] == {"command": "notes", "args": ["serve"], "env": {"N": "1"}}, read
        assert read["web"] == {"url": "http://127.0.0.1:10/mcp"}, read
        assert "headed" not in read and "acpish" not in read and "late" not in read, read
    print("ok")


def drive_lifecycle(binary):
    """Capabilities and lifecycle: auth/status, session/status, session/set_title, session/delete."""
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def recv(i):
        notes = []
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if "method" not in frame and frame.get("id") == i:
                return frame, notes
            notes.append(frame)

    try:
        call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
        init, _ = recv(1)
        caps = init["result"]["capabilities"]
        assert caps["auth"]["status"] == {}, caps
        assert caps["session"]["delete"] == {}, caps
        assert caps["session"]["status"] == {}, caps
        assert caps["session"]["title"] == {}, caps

        # Cold auth/status before session/new bootstraps cleanly.
        call(2, "auth/status")
        auth, _ = recv(2)
        assert auth["result"] == {"state": "authenticated"}, auth

        # Missing sessionId / unknown session checks before creation.
        call(3, "session/status")
        assert recv(3)[0]["error"]["code"] == -32602
        call(4, "session/status", sessionId=MISSING)
        miss, _ = recv(4)
        assert miss["error"]["code"] == -32002 and miss["error"]["data"]["sessionId"] == MISSING, miss

        call(5, "session/set_title", sessionId=MISSING, title="Valid")
        miss_t, _ = recv(5)
        assert miss_t["error"]["code"] == -32002 and miss_t["error"]["data"]["sessionId"] == MISSING, miss_t
        call(6, "session/set_title", sessionId=CASCADE, title="   ")
        assert recv(6)[0]["error"]["code"] == -32602
        call(7, "session/set_title", sessionId=CASCADE, title="one\ntwo")
        assert recv(7)[0]["error"]["code"] == -32602

        call(8, "session/delete")
        assert recv(8)[0]["error"]["code"] == -32602
        call(9, "session/delete", sessionId=MISSING)
        assert recv(9)[0]["result"] == {}

        # Open session lifecycle.
        call(10, "session/new", cwd="/work", mcpServers=[])
        created, _ = recv(10)
        assert created["result"]["sessionId"] == CASCADE, created

        call(11, "session/status", sessionId=CASCADE)
        st, _ = recv(11)
        assert st["result"]["status"] == "open", st
        assert st["result"]["state"]["state"] in ("idle", "running"), st

        call(12, "session/set_title", sessionId=CASCADE, title="  Renamed Open  ")
        titled, notes = recv(12)
        assert titled["result"] == {"title": "Renamed Open"}, titled
        assert any(
            n.get("method") == "session/update"
            and n["params"]["update"].get("sessionUpdate") == "session_info_update"
            and n["params"]["update"].get("title") == "Renamed Open"
            for n in notes
        ), notes

        call(13, "session/list", cwd="/work")
        listed, _ = recv(13)
        assert listed["result"]["sessions"][0]["title"] == "Renamed Open", listed

        # Close -> status becomes saved; set_title still works on saved session.
        call(14, "session/close", sessionId=CASCADE)
        recv(14)
        call(15, "session/status", sessionId=CASCADE)
        st_saved, _ = recv(15)
        assert st_saved["result"] == {"status": "saved"}, st_saved
        call(16, "session/set_title", sessionId=CASCADE, title="Renamed Saved")
        titled_saved, _ = recv(16)
        assert titled_saved["result"] == {"title": "Renamed Saved"}, titled_saved

        # Delete -> removed from list; status and resume fail with -32002 + data.sessionId.
        call(17, "session/delete", sessionId=CASCADE)
        deleted, _ = recv(17)
        assert deleted["result"] == {}, deleted
        call(18, "session/list", cwd="/work")
        assert recv(18)[0]["result"]["sessions"] == []
        call(19, "session/status", sessionId=CASCADE)
        st_gone, _ = recv(19)
        assert st_gone["error"]["code"] == -32002 and st_gone["error"]["data"]["sessionId"] == CASCADE, st_gone
        call(20, "session/resume", sessionId=CASCADE, cwd="/work", mcpServers=[])
        res_gone, _ = recv(20)
        assert res_gone["error"]["code"] == -32002 and res_gone["error"]["data"]["sessionId"] == CASCADE, res_gone
    finally:
        child.kill()
        child.wait(timeout=5)


def drive_auth_signed_out(binary):
    """auth/status must report unauthenticated instead of -32000 when bootstrap requires auth."""
    env = {**os.environ, "ACP_SCENARIO": "bootstrap-unauth"}
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
    )
    try:
        child.stdin.write(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": 2, "info": {"name": "probe", "version": "1"}, "capabilities": {}},
        }) + "\n")
        child.stdin.flush()
        while True:
            frame = json.loads(child.stdout.readline())
            if "method" not in frame and frame.get("id") == 1:
                break
        child.stdin.write(json.dumps({
            "jsonrpc": "2.0", "id": 2, "method": "auth/status", "params": {},
        }) + "\n")
        child.stdin.flush()
        while True:
            frame = json.loads(child.stdout.readline())
            if "method" not in frame and frame.get("id") == 2:
                assert frame["result"] == {"state": "unauthenticated"}, frame
                break
    finally:
        child.kill()
        child.wait(timeout=5)


def check_loan(child, launch, binary, env):
    """Run the registered helper against the live socket and answer as the ACP client."""
    assert os.path.samefile(launch["command"], binary), launch
    requests = set()
    with subprocess.Popen([launch["command"], *launch["args"]], env=env, text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as loan:
        def mcp(i, method, **params):
            print(json.dumps(dict(jsonrpc="2.0", id=i, method=method, params=params)), file=loan.stdin, flush=True)
            msg = next(f for f in map(json.loads, child.stdout) if "id" in f)
            assert msg.get("method") == "mcp/message", msg
            p = msg["params"]
            assert p["serverId"] == "tools" and p["sessionId"] == CASCADE, p
            assert p["requestId"] and p["requestId"] not in requests, p
            requests.add(p["requestId"])
            assert p["method"] == ("server/discover" if method == "initialize" else method), p
            if method == "initialize":
                result = dict(supportedVersions=["2026-07-28"], capabilities={"tools": {}})
            elif method == "tools/list":
                result = dict(tools=[dict(name="stamp", inputSchema={"type": "object"})])
            else:
                assert p["params"]["name"] == "stamp" and p["params"]["arguments"] == {"n": 7}, p
                result = dict(content=[dict(type="text", text="stamped:7")])
            result.update(resultType="complete", cacheScope="private", ttlMs=0,
                          _meta={"io.modelcontextprotocol/serverInfo": dict(name="fixture", version="1")})
            print(json.dumps(dict(jsonrpc="2.0", id=msg["id"], result=dict(result=result))),
                  file=child.stdin, flush=True)
            reply = json.loads(loan.stdout.readline())
            assert reply["id"] == i and "result" in reply, reply
            return reply["result"]

        hello = mcp(1, "initialize", protocolVersion="2025-11-25", capabilities={},
                    clientInfo=dict(name="fixture", version="1"))
        assert hello["capabilities"]["tools"] == {}, hello
        print(json.dumps(dict(jsonrpc="2.0", method="notifications/initialized")), file=loan.stdin, flush=True)
        assert [t["name"] for t in mcp(2, "tools/list")["tools"]] == ["stamp"]
        result = mcp(3, "tools/call", name="stamp", arguments={"n": 7})
        assert not result.get("isError") and result["content"] == [{"type": "text", "text": "stamped:7"}], result


def guard_native_open(binary):
    """Exercise the public launch, including the outer hook overlay and tool loan."""
    with tempfile.TemporaryDirectory(prefix="cascade-") as tmp:
        home = Path(tmp)
        # Only this executable is on PATH. A wrong launch cannot hit an installed donor.
        donor = home / "agy"
        donor.write_text(f"#!{sys.executable} -I\n"
                         "import os, sys\n"
                         "assert sys.argv[1:] == ['server', 'run'], sys.argv\n"
                         f"os.execl(sys.executable, sys.executable, '-I', {os.path.abspath(__file__)!r}, '--donor')\n")
        donor.chmod(0o700)
        config = home / "targets.json"
        config.write_text(json.dumps({"targets": [{
            "id": "agy", "harness_label": "Antigravity", "acp_version": 2, "transport": "local", "command": binary,
            "args": ["acp", "cascade", "--home-overlay", "--agent-name", "bridge", "--", "agy", "server", "run"],
            "hooks": {"transport": "command", "format": "named_event_groups",
                      "overlay": {"env_key": "HOME", "base_dir": "~", "preserve_subdirs": [".gemini", ".gemini/config"],
                                  "config_rel_path": ".gemini/config/hooks.json",
                                  "staged_files": [{"rel_path": ".gemini/config/agents/bridge.md",
                                                    "content": BRIDGE}]},
                      "reply_style": "inject_system_steps",
                      "events": [{"wire_event": "PreToolUse", "kind": "tool_before", "matcher": "*", "timeout_secs": 5}]},
        }]}))
        record = home / "launch.json"
        env = {"PATH": tmp, "HOME": tmp, "XDG_RUNTIME_DIR": tmp, "ACP_SCENARIO": "server-mode",
               "ACP_SERVER_RECORD": str(record), "ACP_CHECK_BRIDGE": "1"}
        # A catalog probe has no hook broker but still needs the staged agent.
        def discover():
            result = subprocess.run(
                [binary, "acp", "list", "--stream", "--target", "agy", "--config", config,
                 "--cache", home / "cache.json"],
                env={k: v for k, v in env.items() if k != "ACP_CHECK_BRIDGE"},
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20, check=True,
            )
            return [m["key"] for m in json.loads(result.stdout.splitlines()[-1])["models"]]

        assert "agy/gemini-helium" in discover()
        assert json.loads(record.read_text())["started"][0]["agentScriptItem"] == SCRIPT
        record.unlink()
        original = config.read_text()
        without_bridge = json.loads(original)
        without_bridge["targets"][0]["hooks"]["overlay"]["staged_files"] = []
        config.write_text(json.dumps(without_bridge))
        assert not discover() and not record.exists(), "stale catalog or unguarded launch"
        config.write_text(original)

        with subprocess.Popen([binary, "acp", "open", "--config", config, "agy/gemini-helium"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env) as child:
            def ask(i, method, **params):
                child.stdin.write(json.dumps({"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
                child.stdin.flush()
                for line in child.stdout:
                    frame = json.loads(line)
                    if frame.get("id") == i and "method" not in frame:
                        return frame
                raise AssertionError("open closed before " + method)

            try:
                init = ask(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
                caps = init["result"]["capabilities"]["session"]
                assert caps["mcp"]["acp"] == {}, caps
                assert caps["_meta"]["roger.sameTurnSteering"] == "messageId/1", caps
                # Missing bridge is not permission to start with the donor's defaults.
                denied = ask(2, "session/new", cwd=tmp, mcpServers=[])
                assert denied.get("error", {}).get("code") == -32603, denied
                assert "bridge" in denied["error"]["message"], denied
                assert not record.exists(), "started despite the missing bridge"
                assert "result" in ask(3, "session/options", cwd=tmp)
                new = ask(4, "session/new", cwd=tmp,
                          mcpServers=[{"type": "acp", "name": "client", "serverId": "tools"}])
                assert new["result"]["sessionId"] == CASCADE, new
                state = json.loads(record.read_text())
                started, = state["started"]
                assert started["agentScriptItem"] == SCRIPT, started
                assert state["refreshes"] and list(state["mcp_servers"]) == ["client"], state
                launch = state["mcp_servers"]["client"]
                assert launch["args"][:3] == ["acp", "lend", "--socket"], launch
                assert Path(launch["args"][-1]).is_socket()
                # A broken relay can otherwise leave both peers waiting for a reply.
                deadline = threading.Timer(10, child.kill)
                deadline.start()
                try:
                    check_loan(child, launch, binary, env)
                finally:
                    deadline.cancel()
                assert not (home / ".gemini/config/agents/bridge.md").exists()

                # Exercise the managed route beyond setup: native reads and loan lifetime.
                assert ask(5, "auth/status")["result"] == {"state": "authenticated"}
                quota = ask(6, "quota/status")["result"]
                assert quota["pools"][0]["meters"][0]["usedPercent"] == 50, quota
                assert ask(7, "session/status", sessionId=CASCADE)["result"]["status"] == "open"
                assert ask(8, "session/close", sessionId=CASCADE)["result"] == {}
                assert not Path(launch["args"][-1]).exists(), "closed session retained its loan socket"
                assert ask(9, "session/status", sessionId=CASCADE)["result"] == {"status": "saved"}
                renamed = ask(10, "session/set_title", sessionId=CASCADE, title="Saved native session")
                assert renamed["result"]["title"] == "Saved native session", renamed
                listed = ask(11, "session/list", cwd=tmp)["result"]["sessions"]
                assert [(s["sessionId"], s["title"]) for s in listed] == [(CASCADE, "Saved native session")]
                assert ask(12, "session/delete", sessionId=CASCADE)["result"] == {}
                gone = ask(13, "session/status", sessionId=CASCADE)["error"]
                assert gone["code"] == -32002 and gone["data"]["sessionId"] == CASCADE, gone
            finally:
                child.stdin.close()
                child.wait(timeout=5)


if __name__ == "__main__":
    if "--donor" in sys.argv[1:]:
        serve()
    elif os.environ.get("ACP_SCENARIO") == "server-mode":
        root = tempfile.mkdtemp(prefix="acp-cascade-server-")
        record_file = os.path.join(root, "server-record.json")
        agents = os.path.join(root, ".gemini", "config", "agents")
        antigrav = os.path.join(root, ".gemini", "antigravity-cli", "daemon")
        os.makedirs(agents, exist_ok=True)
        os.makedirs(antigrav, exist_ok=True)
        with open(os.path.join(agents, "bridge.md"), "w") as out:
            out.write(BRIDGE)
        # Seed a pre-existing lock in incoming HOME to prove the overlay isolates daemon/.
        with open(os.path.join(antigrav, "cli-server.json"), "w") as out:
            json.dump({"port": 1, "csrfToken": "stale-host-daemon"}, out)
        env = {**os.environ, "HOME": root, "ACP_SERVER_RECORD": record_file}
        child = subprocess.Popen(
            [sys.argv[1], "acp", "cascade", "--home-overlay", "--agent-name", "bridge",
             "--mcp-ready-wait-ms", "0", "--", sys.executable, "-I", __file__, "--donor"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
        )

        def call(i, method, **params):
            child.stdin.write(json.dumps(
                {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
            child.stdin.flush()

        def recv(i):
            notes = []
            while True:
                line = child.stdout.readline()
                assert line, "adapter closed early"
                frame = json.loads(line)
                if "method" not in frame and frame.get("id") == i:
                    return frame, notes
                notes.append(frame)

        try:
            call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"},
                 capabilities={"session": {"rewind": {}}})
            init, _ = recv(1)
            caps = init["result"]["capabilities"]
            steering = "roger.sameTurnSteering"
            assert caps["session"].get("_meta", {}).get(steering) == "messageId/1", caps
            assert caps["session"]["options"] == {}, caps
            assert caps["session"]["archive"] == {}, caps
            assert caps["session"]["rewind"] == {}, caps
            assert caps["_meta"]["roger"]["nativeMcpProfile"] is True, caps

            call(2, "session/options", cwd="/work")
            opts, _ = recv(2)
            model_opt = [o for o in opts["result"]["configOptions"] if o["configId"] == "model"][0]
            assert [m["value"] for m in model_opt["options"]] == ["gemini-4-neon", "gemini-helium"], model_opt

            def current(frame):
                return {o["configId"]: o["currentValue"] for o in frame["result"]["configOptions"]}

            # Malformed initial options fail setup before the donor hears of it.
            helium = {"configId": "model", "type": "id", "value": "gemini-helium"}
            for method, extra in [("session/new", {}), ("session/resume", {"sessionId": CASCADE}),
                                  ("session/fork", {"sessionId": CASCADE})]:
                for bad in [{"model": "gemini-helium"}, [{"type": "id", "value": "x"}], [helium, helium],
                            [{"configId": "x", "type": "_x", "value": "y"}],
                            [{"configId": "x", "type": "boolean", "value": "true"}],
                            [{"configId": "x", "type": "id", "value": True}]]:
                    call(30, method, cwd="/work", mcpServers=[], configOptions=bad, **extra)
                    assert recv(30)[0]["error"]["code"] == -32602, (method, bad)
            assert not os.path.exists(record_file), "malformed setup reached the donor"

            # Values that are not offered are ignored; the rest apply in order.
            call(3, "session/new", cwd="/work",
                 mcpServers=[{"type": "stdio", "name": "pi", "command": "/bin/true", "args": []}],
                 systemPrompt={"mode": "append", "content": [{"type": "text", "text": "Keep concise"}]},
                 configOptions=[{"configId": "unknown", "type": "id", "value": "x"},
                                {"configId": "mode", "type": "boolean", "value": True},
                                {"configId": "thought_level", "type": "id", "value": "low"},
                                {"configId": "model", "type": "id", "value": "no-such-model"}])
            created, notes = recv(3)
            assert created["result"]["sessionId"] == CASCADE, created
            assert not notes, notes
            assert current(created) == {"model": "gemini-4-neon", "thought_level": "high"}, created
            for config_id, value in [("unknown", "x"), ("model", "no-such-model"), ("thought_level", "low")]:
                call(31, "session/set_config_option", sessionId=CASCADE, configId=config_id, type="id", value=value)
                assert recv(31)[0]["error"]["code"] == -32602, config_id
            assert created["result"]["availableCommands"] == [
                {"type": "command", "name": "compact", "description": "Summarize conversation context"}
            ], created

            # Select gemini-helium + low thinking -> M_HELIUM_LOW on wire.
            call(4, "session/set_config_option", sessionId=CASCADE, configId="model",
                 type="select", value="gemini-helium")
            set_m, _ = recv(4)
            thought_opt = [o for o in set_m["result"]["configOptions"] if o["configId"] == "thought_level"][0]
            assert [t["value"] for t in thought_opt["options"]] == ["low", "high"], thought_opt
            call(5, "session/set_config_option", sessionId=CASCADE, configId="thought_level",
                 type="select", value="low")
            set_t, _ = recv(5)
            assert [o for o in set_t["result"]["configOptions"]
                    if o["configId"] == "thought_level"][0]["currentValue"] == "low", set_t

            # Second session/new with updated mcpServers succeeds dynamically via RefreshMcpServers.
            call(6, "session/new", cwd="/work",
                 mcpServers=[{"type": "stdio", "name": "pi", "command": "/bin/echo", "args": ["v2"]}],
                 configOptions=[helium, {"configId": "thought_level", "type": "id", "value": "low"}])
            created2, _ = recv(6)
            assert created2["result"]["sessionId"] == CASCADE, created2
            assert current(created2) == {"model": "gemini-helium", "thought_level": "low"}, created2

            # Prompt streams tool_call_update(cancel) -> tool_call/cancel -> thought + text + usage + cursor.
            call(7, "session/prompt", sessionId=CASCADE, idempotencyKey="sm-1",
                 prompt=[{"type": "text", "text": "go"},
                         {"type": "image", "data": "iVBORw0KGgo=", "mimeType": "image/png"}])
            receipt, pre_notes = recv(7)
            assert receipt["result"]["messageId"], receipt
            thoughts, answer, usage_seen, cursor_id, cancel_sent = "", "", False, None, False
            charged = []
            auto, echoes, running = [], [], 0
            tool_outputs, sibling_states = [], []
            primary = receipt["result"]["messageId"]
            insertion = None
            all_notes = list(pre_notes)
            settled = None
            while settled is None:
                for frame in all_notes:
                    u = frame.get("params", {}).get("update", {})
                    kind = u.get("sessionUpdate")
                    if kind == "user_message":
                        echoes.append(u["messageId"])
                    if kind == "state_update" and u.get("state") == "running":
                        running += 1
                    if kind == "compaction_update":
                        auto.append(u)
                    if kind == "tool_call_update" and u["toolCallId"] == "call_race":
                        sibling_states.append(u["status"])
                        if u["status"] == "pending":
                            assert (u.get("capabilities") or {}).get("cancel") is None, u
                            call(75, "tool_call/cancel", sessionId=CASCADE, toolCallId="call_race")
                            reply, extra = recv(75)
                            assert reply["error"]["code"] == -32602, reply
                            all_notes.extend(extra)
                        elif u["status"] == "in_progress":
                            assert u["capabilities"]["cancel"] == {}, u
                            call(76, "tool_call/cancel", sessionId=CASCADE, toolCallId="call_race")
                            reply, extra = recv(76)
                            assert reply["result"] == {}, reply
                            all_notes.extend(extra)
                        else:
                            assert u["capabilities"] is None and u["rawOutput"]["resultString"] == "Two", u
                    if kind == "tool_call_update" and u.get("toolCallId") == "call_live" and "rawOutput" in u:
                        if u["status"] == "cancelled":
                            assert u["capabilities"] is None, u
                        tool_outputs.append((u["status"], u["rawOutput"]))
                    if kind == "tool_call_update" and u.get("toolCallId") == "call_live" and not cancel_sent:
                        assert u.get("capabilities", {}).get("cancel") == {}, u
                        for rid, target, code in [(70, "", -32602), (71, "stale", -32000), (72, primary, None)]:
                            call(rid, "session/prompt", sessionId=CASCADE, idempotencyKey=f"sm-{rid}",
                                 prompt=[{"type": "text", "text": "steer"}], _meta={steering: target})
                            reply, extra = recv(rid)
                            all_notes.extend(extra)
                            if code:
                                assert reply["error"]["code"] == code, reply
                            else:
                                insertion = reply["result"]["messageId"]
                                assert insertion != primary
                        # Ordinary prompts wait. A retry of a held key joins it; once
                        # every waiter cancels, the prompt never reaches the donor.
                        call(74, "session/prompt", sessionId=CASCADE, prompt=[])
                        reply, extra = recv(74)
                        assert reply["error"]["code"] == -32602, reply
                        all_notes.extend(extra)
                        for rid, key, text in [(80, "dropped", "dropped"), (81, "held", "next"),
                                               (82, "dropped", "dropped"), ("81", "held", "next")]:
                            call(rid, "session/prompt", sessionId=CASCADE, idempotencyKey=key,
                                 prompt=[{"type": "text", "text": text}])
                        for rid in (80, 82):
                            child.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "$/cancel_request",
                                                          "params": {"requestId": rid}}) + "\n")
                        child.stdin.flush()
                        for rid in (80, 82):
                            reply, extra = recv(rid)
                            assert reply["error"]["code"] == -32800, reply
                            all_notes.extend(extra)
                        # A caller-supplied native index cannot redirect the request.
                        call(8, "tool_call/cancel", sessionId=CASCADE, toolCallId="call_live", stepIndices=[7])
                        reply, extra = recv(8)
                        assert reply["result"] == {}, reply
                        all_notes.extend(extra)
                        cancel_sent = True
                    elif kind == "agent_thought_chunk":
                        thoughts += u["content"]["text"]
                    elif kind == "agent_message_chunk":
                        answer += u["content"]["text"]
                    elif kind == "usage_update":
                        if u.get("used") == 5300:
                            assert not auto, "context_summary check started a phantom compaction"
                        usage_seen = u.get("used", 0) > 0
                    elif kind == "token_usage":
                        charged.append(u)
                    elif kind == "cursor_update":
                        if u.get("capabilities", {}).get("rewind") == {}:
                            cursor_id = u["cursorId"]
                    elif kind == "state_update" and u.get("stopReason"):
                        settled = u
                all_notes.clear()
                if settled is None:
                    line = child.stdout.readline()
                    assert line, "closed before prompt settled"
                    frame = json.loads(line)
                    if "method" in frame:
                        all_notes.append(frame)
            assert echoes == [primary, insertion] and running == 1, (echoes, running)
            assert sibling_states == ["pending", "in_progress", "completed"], sibling_states
            assert tool_outputs[:-1] == [
                ("in_progress", {"progress": n, "progressTotal": 3, "progressMessage": "reading"})
                for n in (1, 2)
            ], tool_outputs
            assert tool_outputs[-1][0] == "cancelled" and tool_outputs[-1][1]["serverName"] == "pi", tool_outputs
            assert settled["usage"] == {"inputTokens": 5000, "outputTokens": 50, "totalTokens": 5050,
                                        "cachedReadTokens": 1000, "cachedWriteTokens": 0,
                                        "thoughtTokens": 20}, settled
            assert charged == [{"sessionUpdate": "token_usage", "usage": settled["usage"],
                                "model": "gemini-helium-low"}], charged

            def until_settled(notes=()):
                seen = list(notes)
                while not any(n.get("params", {}).get("update", {}).get("stopReason") for n in seen):
                    line = child.stdout.readline()
                    assert line, "closed before the prompt settled"
                    seen.append(json.loads(line))
                return seen

            # The surviving held prompt runs next, once, with its own usage.
            first, pre = recv(81)
            joined, more = recv("81")
            assert first["result"] == joined["result"], (first, joined)
            seen = until_settled(pre + more)
            assert all(n.get("params", {}).get("update", {}).get("messageId") != "retained" for n in seen), seen
            states = [u for u in (n["params"]["update"] for n in seen if n.get("method") == "session/update")
                      if u["sessionUpdate"] == "state_update"]
            assert [u["state"] for u in states] == ["running", os.environ["ACP_STOP_STATE"]], states
            assert states[-1]["usage"]["totalTokens"] == 10, states
            images = {}
            for note in seen:
                u = note.get("params", {}).get("update", {})
                if u.get("sessionUpdate") != "tool_call_update" or u["toolCallId"] not in ("art", "outside"):
                    continue
                assert u["name"] == "generate_image" and u["status"] == "completed", u
                raw = u["rawOutput"]
                assert raw["imageName"] == "name" and raw["prompt"] == "gray", raw
                assert raw["aspectRatio"] == "1:1" and raw["modelName"] == "fixture-image-model", raw
                media = raw["generatedMedia"]
                assert media["mimeType"] == "image/jpeg" and media["inlineData"] == "", media
                if u["toolCallId"] == "art":
                    assert media["uri"].endswith(f"/.gemini/antigravity-cli/brain/{CASCADE}/name.jpg"), media
                else:
                    assert media["uri"] == (Path(root) / "name.jpg").as_uri(), media
                images.setdefault(u["toolCallId"], []).extend(
                    item["content"] for item in u.get("content", [])
                    if item["type"] == "content" and item["content"]["type"] == "image")
            assert images.get("outside") == [], images
            assert len(images.get("art", [])) == 1, images
            art = images["art"][0]
            assert art["mimeType"] == "image/jpeg" and art["data"] == JPEG, art
            call(83, "session/prompt", sessionId=CASCADE, idempotencyKey="held",
                 prompt=[{"type": "text", "text": "next"}])
            again, _ = recv(83)
            assert again["result"] == first["result"], again
            call(73, "session/prompt", sessionId=CASCADE, idempotencyKey="sm-late",
                 prompt=[{"type": "text", "text": "late"}], _meta={steering: primary})
            assert recv(73)[0]["error"]["code"] == -32000
            assert thoughts == "pondering...", thoughts
            assert answer == "SERVER_MODE_OK", answer
            for rid, tool in enumerate(("call_live", "call_race", "unknown"), 77):
                call(rid, "tool_call/cancel", sessionId=CASCADE, toolCallId=tool)
                assert recv(rid)[0]["error"]["code"] == -32602, tool
            assert usage_seen, "expected usage_update"
            assert cursor_id is not None, "expected rewindable cursor_update"
            assert settled["state"] == os.environ["ACP_STOP_STATE"], settled
            assert [c["status"] for c in auto] == [
                "in_progress", "cancelled", "in_progress", "failed", "in_progress", "failed",
            ], auto
            assert len({c["compactionId"] for c in auto}) == 3
            for start, end in zip(auto[::2], auto[1::2]):
                assert start["compactionId"] == end["compactionId"]

            # Rewind and Fork at step cursor.
            call(9, "session/fork", sessionId=CASCADE, cwd="/work", mcpServers=[], cursorId=cursor_id,
                 configOptions=[{"configId": "model", "type": "id", "value": "no-such-model"},
                                {"configId": "thought_level", "type": "id", "value": "high"}])
            forked, _ = recv(9)
            assert current(forked) == {"model": "gemini-helium", "thought_level": "high"}, forked
            assert forked["result"]["sessionId"] == "22222222-3333-4444-5555-666666666666", forked
            assert "availableCommands" not in forked["result"], forked

            # Rewinding active work cancels it before cutting history.
            call(95, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "hold"}])
            admitted, r_notes = recv(95)
            assert admitted["result"]["messageId"]
            while not any(n.get("params", {}).get("update", {}).get("messageId") == admitted["result"]["messageId"]
                          for n in r_notes):
                r_notes.append(json.loads(child.stdout.readline()))
            call(10, "session/rewind", sessionId=CASCADE, cursorId=cursor_id)
            rewound, more = recv(10)
            r_notes.extend(more)
            changes = [f.get("params", {}).get("update", {}) for f in r_notes]
            assert [u.get("stopReason") or u["sessionUpdate"] for u in changes
                    if u.get("stopReason") or u.get("sessionUpdate") == "session_rewound"] == [
                        "cancelled", "session_rewound"], changes
            assert rewound["result"] == {}, rewound
            assert any(
                n.get("params", {}).get("update", {}).get("sessionUpdate") == "available_commands_update"
                and n["params"]["update"]["availableCommands"] == [
                    {"type": "command", "name": "compact", "description": "Summarize conversation context"}
                ]
                for n in r_notes
            ), r_notes
            assert any(n.get("params", {}).get("update", {}).get("sessionUpdate") == "session_rewound"
                       for n in r_notes), r_notes

            # /compact slash command -> compaction_update(in_progress -> completed + summary).
            call(11, "session/prompt", sessionId=CASCADE, idempotencyKey="sm-compact",
                 prompt=[{"type": "text", "text": "/compact"}])
            c_receipt, c_pre = recv(11)
            # Compaction takes no insertion, and an ordinary prompt waits behind it.
            call(84, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "steer"}],
                 _meta={steering: c_receipt["result"]["messageId"]})
            reply, extra = recv(84)
            assert reply["error"]["code"] == -32000, reply
            c_pre.extend(extra)
            call(85, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "hold"}])
            call(86, "session/set_title", sessionId=CASCADE, title="compact seen")
            c_pre.extend(recv(86)[1])
            compactions = []
            c_settled = None
            buf = list(c_pre)
            while c_settled is None:
                for frame in buf:
                    u = frame.get("params", {}).get("update", {})
                    if u.get("sessionUpdate") == "compaction_update":
                        compactions.append(u)
                    elif u.get("sessionUpdate") == "state_update" and u.get("stopReason"):
                        c_settled = u
                buf.clear()
                if c_settled is None:
                    line = child.stdout.readline()
                    assert line, "closed before compaction settled"
                    frame = json.loads(line)
                    if "method" in frame:
                        buf.append(frame)
            assert [c["status"] for c in compactions] == ["in_progress", "completed"], compactions
            assert compactions[0]["compactionId"] == compactions[1]["compactionId"]
            assert compactions[1]["summary"]
            assert c_settled["usage"]["totalTokens"] == 5220, c_settled

            # Cancel and close both stop the work and drop what waits behind it.
            reply, pre = recv(85)
            assert reply["result"]["messageId"], reply
            call(87, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "never"}])
            child.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "session/cancel",
                                          "params": {"sessionId": CASCADE}}) + "\n")
            child.stdin.flush()
            reply, more = recv(87)
            assert reply["error"]["code"] == -32800, reply
            ended = until_settled(pre + more)[-1]["params"]["update"]
            assert ended["stopReason"] == "cancelled" and "usage" not in ended, ended
            call(88, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "hold"}])
            recv(88)
            call(89, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "never"}])
            call(90, "session/close", sessionId=CASCADE)
            assert recv(89)[0]["error"]["code"] == -32800
            assert recv(90)[0]["result"] == {}

            # Archive / list filters / pagination / unarchive / replay / delete.
            call(12, "session/archive", sessionId=CASCADE)
            assert recv(12)[0]["result"] == {}
            call(13, "session/list", cwd="/work")
            assert CASCADE not in [s["sessionId"] for s in recv(13)[0]["result"]["sessions"]]
            call(14, "session/list", cwd="/work", archived="only")
            only_rows = recv(14)[0]["result"]["sessions"]
            assert [s["sessionId"] for s in only_rows] == [CASCADE] and only_rows[0]["archived"] is True, only_rows
            call(15, "session/list", cwd="/work", cursor="bogus-cursor")
            assert recv(15)[0]["error"]["code"] == -32602
            call(16, "session/unarchive", sessionId=CASCADE)
            assert recv(16)[0]["result"] == {}
            call(17, "session/list", cwd="/work")
            assert CASCADE in [s["sessionId"] for s in recv(17)[0]["result"]["sessions"]]

            call(18, "session/resume", sessionId=CASCADE, cwd="/work", mcpServers=[],
                 replayFrom={"type": "start"},
                 configOptions=[{"configId": "thought_level", "type": "id", "value": "bogus-tier"}])
            resumed, replay_notes = recv(18)
            assert current(resumed) == {"model": "gemini-helium", "thought_level": "low"}, resumed
            assert not any(n.get("params", {}).get("update", {}).get("sessionUpdate") == "token_usage"
                           for n in replay_notes), replay_notes
            assert resumed["result"]["sessionId"] == CASCADE, resumed
            assert any(n.get("params", {}).get("update", {}).get("sessionUpdate") == "replay_complete"
                       for n in replay_notes), replay_notes

            call(91, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "hold"}])
            recv(91)
            call(92, "session/prompt", sessionId=CASCADE, prompt=[{"type": "text", "text": "never"}])
            call(19, "session/delete", sessionId=CASCADE)
            assert recv(92)[0]["error"]["code"] == -32800
            assert recv(19)[0]["result"] == {}

            with open(record_file) as rec_in:
                recorded = json.load(rec_in)
            said = [i.get("text", "/compact") for body in recorded["sends"] for i in body["items"]]
            assert said == ["go", "steer", "next", "hold", "/compact", "hold", "hold", "hold"], said
            assert recorded["started"][0]["agentScriptItem"]["name"] == "bridge", recorded["started"]
            assert recorded["sends"][0]["media"] == [{"inlineData": "iVBORw0KGgo=", "mimeType": "image/png"}]
            assert recorded["sends"][0]["cascadeConfig"]["plannerConfig"]["planModel"] == "M_HELIUM_LOW", recorded["sends"]
            assert recorded["mcp_servers"] == {"pi": {"command": "/bin/echo", "args": ["v2"]}}, recorded
            assert recorded["refreshes"] >= 1, recorded
            assert recorded["cancelled_steps"] == [[CASCADE, [1]], [CASCADE, [7]]], recorded
            assert recorded["deleted"] == [CASCADE], recorded
            assert recorded["summary_deleted"] == [CASCADE], recorded
        finally:
            child.kill()
            child.wait(timeout=5)
            shutil.rmtree(root, ignore_errors=True)
        if os.name == "posix":
            guard_native_open(os.path.abspath(sys.argv[1]))
        print("ok")
    elif os.environ.get("ACP_SCENARIO", "").startswith("readiness"):
        drive_readiness(sys.argv[1], os.environ["ACP_SCENARIO"])
    elif os.environ.get("ACP_SCENARIO", "").startswith("declared"):
        drive_declared(sys.argv[1], "declared")
    elif os.environ.get("ACP_SCENARIO", "") in ("listener-delay", "silent"):
        drive_declared(sys.argv[1], os.environ["ACP_SCENARIO"])
    elif os.environ.get("ACP_SCENARIO") == "interactions":
        drive_interactions(sys.argv[1])
    else:
        drive(sys.argv[1])
