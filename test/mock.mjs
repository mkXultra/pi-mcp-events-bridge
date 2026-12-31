// A test server whose identity lives only in this stdio process.
import { createInterface } from "node:readline";
import { appendFileSync } from "node:fs";
let agent;
const events = "io.modelcontextprotocol/events";
const streams = new Set();
const log = item => appendFileSync(process.argv[2], JSON.stringify([process.pid, item, agent]) + "\n");
const send = msg => console.log(JSON.stringify({ jsonrpc: "2.0", ...msg }));
function push(id, kind, fields) {
  log(kind);
  send({ method: "notifications/events/" + kind, params: {
    ...fields, _meta: { "io.modelcontextprotocol/subscriptionId": id }
  } });
}

for await (const line of createInterface({ input: process.stdin })) {
  const { method, id, params } = JSON.parse(line);
  log(method);
  let result;
  switch (method) {
    case "server/discover":
      result = { supportedVersions: ["2026-07-28"], capabilities: { tools: {}, extensions: { [events]: {} } } };
      break;
    case "tools/list":
      result = { tools: [{ name: "identify", description: "Register identity", inputSchema: { type: "object", properties: {} } }] };
      break;
    case "tools/call":
      agent = "test-agent";
      for (const stream of streams) {
        for (let i = 1; i <= 25; i++) push(stream, "event", {
          name: "inbox", eventId: "evt-" + i, data: { agent }, timestamp: new Date().toISOString()
        });
      }
      result = { content: [{ type: "text", text: agent }] };
      break;
    case "events/list":
      result = { events: [{ name: "inbox", delivery: ["push", "poll"], inputSchema: { type: "object" }, payloadSchema: { type: "object" } }] };
      break;
    case "events/poll":
      result = { events: [], cursor: "42", nextPollMs: 30000 };
      break;
    case "events/stream":
      streams.add(id);
      push(id, "active", { heartbeatMs: 30000 });
      continue;
    case "notifications/cancelled":
      streams.delete(params.requestId);
      continue;
    default:
      send({ id, error: { code: -32601, message: "Method not found" } });
      continue;
  }
  send({ id, result });
}
