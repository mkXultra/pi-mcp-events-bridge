import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter, once } from "node:events";
import { setImmediate } from "node:timers/promises";
import { attach, EVENTS } from "../src/bridge.mjs";
import { discover, Subscriptions } from "../src/events.mjs";

function fixture() {
  const bus = new EventEmitter();
  const controllers = new Map();
  let next = 0;
  function listen(name, fn) {
    bus.on(name, fn);
    return () => bus.off(name, fn);
  }
  const client = {
    protocolVersion: "2026-07-28", serverCapabilities: { extensions: { [EVENTS]: {} } },
    onClose: fn => listen("close", fn),
    onNotification: listen,
    request: async () => ({ events: ["a", "b"].map(name => ({ name, delivery: ["push", "poll"] })) }),
    requestInternal(method, params, { signal }, connecting, { onId }) {
      assert.equal(method, "events/stream");
      const id = ++next;
      onId(id);
      controllers.set(id, signal);
      bus.emit("request", id);
      return new Promise((resolve, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
    }
  };
  const events = [], warnings = [];
  const manager = new Subscriptions(e => events.push(e), w => warnings.push(w));
  function push(id, type, params = {}) {
    bus.emit("notifications/events/" + type, {
      ...params, _meta: { "io.modelcontextprotocol/subscriptionId": id }
    });
  }
  async function start(name) {
    const requested = once(bus, "request");
    const ready = manager.start(client, { server: "chat", name });
    const [id] = await requested;
    push(id, "active");
    return ready;
  }
  return { client, events, warnings, bus, manager, controllers, push, start };
}

test("the hook reuses the original client and restores the prototype", async () => {
  const { client } = fixture();
  const original = () => Promise.resolve(client);
  const proto = { getClient: original };
  const bridge = attach(proto);
  assert.throws(() => attach(proto), /already/);
  const server = Object.assign(Object.create(proto), { name: "chat", entry: { config: { command: "fixture" } } });
  assert.equal(await server.getClient(), client);
  assert.equal(await bridge.client("chat"), client);
  server.entry.config.exposure = "hidden";
  await assert.rejects(bridge.client("chat"), /No available/);
  server.entry.config.exposure = "codemode";
  server.entry.config.enabled = false;
  await assert.rejects(bridge.client("chat"), /No available/);
  server.entry.config.enabled = true;
  assert.equal(await bridge.client("chat"), client);
  client.serverCapabilities = {};
  await assert.rejects(bridge.client("chat"), /advertise/);
  bridge.detach();
  assert.equal(proto.getClient, original);
});

test("discovery follows cursors and rejects loops", async () => {
  const client = { request: async (_, p) => p.cursor ? { events: [2] } : { events: [1], nextCursor: "next" } };
  assert.deepEqual(await discover(client), [1, 2]);
  await assert.rejects(discover({ request: async () => ({ events: [], nextCursor: "x" }) }), /pagination/);
});

test("streams route by id, ignore duplicates and stop independently", async () => {
  const { manager, events, start, push, controllers, bus } = fixture();
  const a = await start("a");
  await start("b");
  push(2, "event", { eventId: "1", name: "a" });
  push(1, "event", { eventId: "1", name: "a" });
  push(1, "event", { eventId: "1", name: "a" });
  manager.stop(a.id);
  push(1, "event", { eventId: "2", name: "a" });
  push(2, "event", { eventId: "1", name: "b" });
  assert.deepEqual(events.map(e => e.name), ["a", "b"]);
  assert.equal(controllers.get(1).aborted, true);
  assert.equal(controllers.get(2).aborted, false);
  bus.emit("close");
  await setImmediate();
  assert.deepEqual(manager.list(), []);
  assert.equal(controllers.get(2).aborted, true);
  assert.deepEqual(bus.eventNames(), []);
});

test("a server termination stops only its subscription", async () => {
  const { manager, start, push, warnings } = fixture();
  await start("a");
  await start("b");
  push(1, "terminated");
  await setImmediate();
  assert.deepEqual(manager.list().map(s => s.name), ["b"]);
  assert.match(warnings[0], /terminated/);
  manager.clear();
});

test("cancellation while waiting for active removes listeners", async () => {
  const { manager, bus, client } = fixture();
  const controller = new AbortController();
  const sent = once(bus, "request");
  const started = manager.start(client, { server: "chat", name: "a" }, controller.signal);
  await sent;
  controller.abort();
  await assert.rejects(started, /cancelled/);
  await setImmediate();
  assert.deepEqual(bus.eventNames(), []);
  assert.deepEqual(manager.list(), []);
});

test("event limit stops a noisy stream", async () => {
  const { manager, events, start, push } = fixture();
  await start("a");
  for (let i = 0; i < 25; i++) push(1, "event", { eventId: String(i), name: "a" });
  assert.equal(events.length, 20);
  assert.deepEqual(manager.list(), []);
});

test("polling carries the cursor and delivers one copy", async () => {
  const { client, manager, events } = fixture();
  const cursors = [];
  const list = client.request;
  const item = { name: "a", eventId: "x" };
  client.request = async (method, params) => {
    if (method === "events/list") return list();
    cursors.push(params.cursor);
    return params.cursor === null ? { events: [], cursor: "first", hasMore: true } :
      { events: [item, item], cursor: "second" };
  };
  await manager.start(client, { server: "chat", name: "a", mode: "poll" });
  try {
    await new Promise(resolve => setTimeout(resolve, 400));
    assert.deepEqual(cursors, [null, "first"]);
    assert.equal(events.length, 1);
  } finally { manager.clear(); }
});
