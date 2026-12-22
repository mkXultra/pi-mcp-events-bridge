import { setTimeout as sleep } from "node:timers/promises";

const subscriptionId = "io.modelcontextprotocol/subscriptionId";
const maxEvents = 20;

export async function discover(client, signal) {
  const result = [];
  let cursor;
  const seen = new Set();
  do {
    const page = await client.request("events/list", cursor ? { cursor } : {}, { signal });
    if (!Array.isArray(page.events)) throw new Error("Invalid events/list response.");
    result.push(...page.events);
    cursor = page.nextCursor;
    if (cursor && (seen.has(cursor) || seen.size >= 100)) throw new Error("Invalid events/list pagination.");
    seen.add(cursor);
  } while (cursor);
  return result;
}

export class Subscriptions {
  #active = new Map();
  #nextId = 1;

  constructor(deliver, warn) {
    this.deliver = deliver;
    this.warn = warn;
  }

  list() {
    return [...this.#active.values()].map(s => ({ id: s.id, server: s.server, name: s.name, mode: s.mode, count: s.count }));
  }

  stop(id) {
    const entry = this.#active.get(id);
    if (!entry) return false;
    this.#active.delete(id);
    entry.controller.abort();
    return true;
  }

  clear() {
    for (const id of this.#active.keys()) this.stop(id);
  }

  async start(client, params, signal) {
    const { server, name, arguments: args = {}, mode = "auto" } = params;
    const descriptor = (await discover(client, signal)).find(event => event.name === name);
    if (!descriptor || !Array.isArray(descriptor.delivery)) throw new Error("Unknown event or missing delivery modes.");
    const push = typeof client.requestInternal === "function" && typeof client.onNotification === "function";
    const supported = descriptor.delivery.filter(m => m === "poll" || (m === "push" && push));
    const selected = mode === "auto" ? (supported.includes("push") ? "push" : "poll") : mode;
    if (!supported.includes(selected)) throw new Error("Requested delivery mode unavailable.");
    signal?.throwIfAborted();
    if (this.#active.size >= 8) throw new Error("Eight subscriptions already active.");
    for (const s of this.#active.values()) {
      if (s.server === server && s.name === name && JSON.stringify(args) === JSON.stringify(s.args)) {
        throw new Error("Already subscribed as " + s.id);
      }
    }
    const id = String(this.#nextId++);
    const controller = new AbortController();
    const entry = { id, server, name, args, mode: selected, controller, count: 0, cursor: null, seen: new Set() };
    this.#active.set(id, entry);
    const cancel = () => this.stop(id);
    signal?.addEventListener("abort", cancel, { once: true });
    const offClose = client.onClose(() => {
      if (this.stop(id)) this.warn("Connection lost. Re-register and subscribe again on " + server + ".");
    });
    controller.signal.addEventListener("abort", offClose, { once: true });
    let ready, fail;
    const started = new Promise((resolve, reject) => { ready = resolve; fail = reject; });
    controller.signal.addEventListener("abort", () => fail(new Error("Subscription cancelled.")), { once: true });
    let confirmed = false;
    const work = selected === "push" ? this.#stream(client, entry, ready) : this.#poll(client, entry, ready);
    work.catch(error => {
      if (controller.signal.aborted) return;
      fail(error);
      if (confirmed) this.warn("Subscription " + id + " ended. " + error.message);
      cancel();
    });
    try {
      await started;
      controller.signal.throwIfAborted();
      confirmed = true;
      return { id, server, name, mode: selected };
    } finally {
      signal?.removeEventListener("abort", cancel);
    }
  }

  #emit(entry, event) {
    if (entry.controller.signal.aborted || event.name !== entry.name || typeof event.eventId !== "string") return;
    if (entry.seen.has(event.eventId)) return;
    entry.seen.add(event.eventId);
    this.deliver({ server: entry.server, subscription: entry.id, name: entry.name,
      eventId: event.eventId, timestamp: event.timestamp, data: event.data });
    if (++entry.count >= maxEvents) {
      this.stop(entry.id);
      this.warn("Subscription " + entry.id + " reached its 20-event limit.");
    }
  }

  async #poll(client, entry, ready) {
    const { signal } = entry.controller;
    while (!signal.aborted) {
      const page = await client.request("events/poll", {
        name: entry.name, arguments: entry.args, cursor: entry.cursor, maxEvents: maxEvents - entry.count
      }, { signal });
      if (signal.aborted) return;
      if (!Array.isArray(page.events)) throw new Error("Invalid poll response.");
      if (page.truncated) this.warn("Event history truncated for subscription " + entry.id);
      for (const event of page.events) this.#emit(entry, event);
      entry.cursor = page.cursor ?? null;
      ready();
      const delay = page.hasMore ? 250 : Math.max(1000, Number(page.nextPollMs) || 30000);
      await sleep(Math.min(delay, 2147483647), undefined, { signal });
    }
  }

  async #stream(client, entry, ready) {
    const { signal } = entry.controller;
    let requestId, timer, active = false;
    const listeners = [];
    let rejectStream;
    const failure = new Promise((_, reject) => { rejectStream = reject; });
    const arm = ms => {
      clearTimeout(timer);
      timer = setTimeout(() => rejectStream(new Error("Stream timed out.")), ms);
    };
    let timeout = 15000;
    const listen = (kind, handle) => {
      const off = client.onNotification("notifications/events/" + kind, p => {
        if (signal.aborted || requestId === undefined || p?._meta?.[subscriptionId] !== requestId) return;
        try {
          handle(p);
          if (!signal.aborted) arm(timeout);
        } catch (error) { rejectStream(error); }
      });
      listeners.push(off);
    };
    try {
      listen("active", p => {
        active = true;
        timeout = Math.min(2147483647, Math.max(3000, 3 * (Number(p.heartbeatMs) || 30000)));
        if (p.truncated) this.warn("Event history truncated for subscription " + entry.id);
        ready();
      });
      listen("heartbeat", () => {});
      listen("event", p => { if (active) this.#emit(entry, p); });
      listen("error", () => this.warn("Recoverable MCP event error on subscription " + entry.id));
      listen("terminated", () => rejectStream(new Error("Subscription terminated by server.")));
      arm(timeout);
      // The public request() hides the id required to separate simultaneous streams.
      const stream = client.requestInternal("events/stream", {
        name: entry.name, arguments: entry.args, cursor: null, heartbeatMs: 30000
      }, { signal, timeoutMs: 0 }, false, { onId: id => { requestId = id; } });
      await Promise.race([stream, failure]);
      throw new Error("Stream closed.");
    } finally {
      clearTimeout(timer);
      for (const off of listeners) off();
    }
  }
}
