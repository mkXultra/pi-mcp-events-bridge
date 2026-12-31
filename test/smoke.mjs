// Run a real Pi CLI against a loopback model fixture and a private stdio server.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, delimiter, join } from "node:path";
import { fileURLToPath } from "node:url";
import { once } from "node:events";

const root = fileURLToPath(new URL("../", import.meta.url));
const home = await mkdtemp(join(tmpdir(), "pi-events-"));
const trace = join(home, "trace");
const source = process.env.PI_TEST_SOURCE || root;
const env = { HOME: home, PATH: dirname(process.execPath) + delimiter + process.env.PATH, VOLTA_HOME: process.env.VOLTA_HOME || join(process.env.HOME, ".volta"), PI_CODING_AGENT_DIR: home,
  PI_OFFLINE: "1", PI_SKIP_VERSION_CHECK: "1" };
if (process.env.PI_TEST_MIRROR) {
  // Exercise the git installer with a local mirror without contacting GitHub.
  Object.assign(env, { GIT_CONFIG_COUNT: "1",
    GIT_CONFIG_KEY_0: "url.file://" + root + ".insteadOf",
    GIT_CONFIG_VALUE_0: "https://github.com/mkXultra/pi-mcp-events-bridge" });
}
async function pi(...args) {
  const child = spawn(process.env.PI_BIN || "pi", args, { env, cwd: home, timeout: 25000, stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; });
  child.stderr.on("data", data => { stderr += data; });
  const [code] = await once(child, "close");
  assert.equal(code, 0, stderr + stdout.slice(-600));
  return stdout;
}

const steps = [
  ["mcp__chat__identify", {}],
  ["mcp_events_list", { server: "chat" }],
  ["mcp_events_subscribe", { server: "chat", name: "inbox", mode: "poll" }],
  ["mcp_events_unsubscribe", { id: "1" }],
  ["mcp_events_subscribe", { server: "chat", name: "inbox" }],
  ...Array.from({ length: 8 }, (_, i) => [
    "mcp_events_subscribe", { server: "chat", name: "inbox", mode: "poll", arguments: { roomName: "room-" + i } }
  ]),
  ["mcp__chat__identify", {}],
  ["mcp_events_list", {}],
  ["mcp_events_unsubscribe", { id: "2" }]
];
let turn = 0, received = false;
const model = createServer(async (req, res) => {
  let body = "";
  for await (const chunk of req) body += chunk;
  const messages = JSON.parse(body).messages;
  if (messages.some(m => {
    const text = JSON.stringify(m);
    return text.includes("Untrusted MCP event") && text.includes("evt-25");
  })) received = true;
  const step = steps[turn++];
  const delta = step ? { role: "assistant", tool_calls: [{
    index: 0, id: "call_" + turn, type: "function",
    function: { name: step[0], arguments: JSON.stringify(step[1]) }
  }] } : { role: "assistant", content: "done" };
  res.writeHead(200, { "Content-Type": "text/event-stream" });
  for (const [part, reason] of [[delta, null], [{}, step ? "tool_calls" : "stop"]]) {
    const payload = { id: "chatcmpl-test", object: "chat.completion.chunk", created: 1234, model: "fixture",
      choices: [{ index: 0, delta: part, finish_reason: reason }] };
    res.write("data: " + JSON.stringify(payload) + "\n\n");
  }
  res.end("data: [DONE]\n\n");
});
try {
  model.listen(0, "127.0.0.1");
  await once(model, "listening");
  const config = (name, value) => writeFile(join(home, name + ".json"), JSON.stringify(value));
  await config("models", { providers: { fixture: { api: "openai-completions", apiKey: "test",
    baseUrl: "http://127.0.0.1:" + model.address().port + "/v1", models: [{ id: "fixture" }] } } });
  await config("mcp", { mcpServers: { chat: { command: process.execPath,
    args: [join(root, "test/mock.mjs"), trace], exposure: "direct", protocol: "2026-07-28" } } });
  console.log("Pi", (await pi("--version")).trim(), "install", source);
  await pi("install", source);
  const output = await pi("--no-session", "--provider", "fixture", "--model", "fixture", "-p", "--mode", "json", "probe");
  const results = output.trim().split("\n").filter(line => line.startsWith("{")).map(line => JSON.parse(line))
    .filter(event => event.type === "tool_execution_end");
  assert.deepEqual(results.map(r => r.toolName), steps.map(s => s[0]));
  for (const r of results) assert.equal(r.isError, false, JSON.stringify(r));
  assert.deepEqual(results[1].result.details.subscriptions, []);
  assert.equal(results[1].result.details.events[0].name, "inbox");
  assert.equal(results[2].result.details.mode, "poll");
  assert.equal(results[4].result.details.mode, "push");
  const active = results.at(-2).result.details.subscriptions;
  assert.equal(active.length, 9);
  assert.equal(active.find(s => s.id === "2").count, 25);
  assert.ok(results[3].result.details.stopped && results.at(-1).result.details.stopped);
  assert.ok(received, "Expected a follow-up containing the 25th pushed event");
  const log = (await readFile(trace, "utf8")).trim().split("\n").map(line => JSON.parse(line));
  assert.equal(new Set(log.map(line => line[0])).size, 1);
  for (const method of ["events/list", "events/poll", "events/stream", "event", "notifications/cancelled"]) {
    assert.ok(log.some(([, name, agent]) => name === method && agent === "test-agent"), method);
  }
  await pi("remove", source);
  console.log("PASS: install, shared identity, 9 subscriptions, poll, 25 push events, follow-up, unsubscribe, remove");
} finally {
  model.close();
  await rm(home, { recursive: true, force: true });
}
