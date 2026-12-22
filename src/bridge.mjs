import { readdirSync, readFileSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";

export const EVENTS = "io.modelcontextprotocol/events";

// Use the exact bundle that launched Pi, never a second copy from node_modules.
function runtimePrototype() {
  const cli = realpathSync(process.argv[1]);
  const bundle = dirname(cli);
  const pkg = JSON.parse(readFileSync(join(bundle, "../../package.json"), "utf8"));
  if (pkg.name !== "@earendil-works/pi-coding-agent" || !["1.10.0", "1.11.0"].includes(pkg.version)) {
    throw new Error("Expected the Pi 1.10.0 or 1.11.0 Node CLI.");
  }
  const chunks = join(bundle, "chunks");
  const files = readdirSync(chunks).filter(name => /^runtime-[\w-]+\.js$/.test(name));
  if (files.length !== 1) throw new Error("Unknown MCP runtime layout.");
  return createRequire(cli)(join(chunks, files[0])).McpServerConnection.prototype;
}

const marker = Symbol.for("pi-mcp-events-bridge.hook");

export function attach(proto = runtimePrototype()) {
  const original = proto.getClient;
  if (typeof original !== "function" || original[marker]) throw new Error("MCP hook unavailable or already installed.");
  const connections = new Map();
  function getClient(...args) {
    const result = original.apply(this, args);
    if (this.entry?.config?.command && !this.closed) connections.set(this.name, this);
    return result;
  }
  getClient[marker] = true;
  proto.getClient = getClient;

  return {
    async client(server) {
      const connection = connections.get(server);
      const config = connection?.entry.config;
      if (!config || connection.closed || config.enabled === false || config.exposure === "hidden") {
        throw new Error("No available built-in stdio connection for " + server + ". Check /mcp and try again.");
      }
      const client = await connection.getClient();
      if (client.protocolVersion !== "2026-07-28" || !client.serverCapabilities?.extensions?.[EVENTS]) {
        throw new Error("Server must advertise MCP Events on protocol 2026-07-28. Check its protocol in mcp.json.");
      }
      return client;
    },
    detach() {
      if (proto.getClient === getClient) proto.getClient = original;
      connections.clear();
    }
  };
}
