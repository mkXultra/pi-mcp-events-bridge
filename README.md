# pi-mcp-events-bridge

Subscribe to [MCP Events (SEP-3415)](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/seps/3415-events-extension.md) in a running Pi session. A subscription uses the **same stdio process** as Pi's built-in MCP tools. If a server stores an identity in memory, registration and event delivery can share that identity.

Experimental. Tested with the npm-distributed Node CLI for Pi **1.10.0 and 1.11.0**. The bridge hooks Pi's internal `McpServerConnection.getClient` at runtime. Other versions and standalone binaries are unsupported. No Pi files are patched on disk.

## Install

```sh
pi install git:github.com/mkXultra/pi-mcp-events-bridge@v0.3.0
```

Alternatively, from a local checkout run `pi install "$PWD"`. Restart Pi or use `/reload`. Check the installation with `/mcp-events`. Remove the Git package with `pi remove git:github.com/mkXultra/pi-mcp-events-bridge@v0.3.0`.

**Upgrading from v0.2.0** — The bridge no longer limits the number of simultaneous subscriptions or the number of events each can receive. Reloading ends current subscriptions. Re-enter any rooms and subscribe again after the reload.

**Upgrading from v0.1.0** — The bridge now accepts any enabled, non-hidden stdio server that advertises MCP Events. The old `/mcp-events allow` command and `PI_MCP_EVENTS_SERVERS` setting no longer control access. Review your configured servers before upgrading. Subscriptions still require an explicit `mcp_events_subscribe` call.

## Try it

1. Configure a trusted stdio server in Pi's [mcp.json](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/mcp.md). It must advertise `io.modelcontextprotocol/events` under `capabilities.extensions` in `server/discover`. Set `"protocol": "2026-07-28"` on a dual-protocol server so Pi uses discovery. Check the connection with `/mcp`.
2. If the server needs registration, use **Pi's built-in tools** for it. A separate adapter may have its own connection.
3. Ask Pi to list events on your server and subscribe to the event you want. For example, “List events on chat. Subscribe to inbox for room dev if available.” The event name and filters depend on your server.
4. Inspect subscriptions with `/mcp-events`. Stop one with `/mcp-events stop 1` or all with `/mcp-events stop all`.

## Tools

| Tool | Arguments |
| --- | --- |
| `mcp_events_list` | No arguments for current subscriptions. Pass `server` for event descriptors and filter schemas. |
| `mcp_events_subscribe` | `server`, `name`, optional `arguments` object and `mode` (`auto`, `push`, `poll`). Returns a local `id`. |
| `mcp_events_unsubscribe` | Local `id` string. |

Auto prefers push via `events/stream`, then polling via `events/poll` if push is unavailable in the descriptor. Each accepted event queues a follow-up model turn. The extension labels the event as untrusted data and limits the serialized message to 8192 characters. **Event data may reach the model provider and session history.** Subscribe only to trusted sources and use narrow filters. The label cannot prevent prompt injection. Model turns may cost money and can invoke tools.

## Limits

- Push and poll subscriptions continue regardless of event count. Stop subscriptions you no longer need to avoid ongoing model costs. The bridge keeps event IDs in memory for deduplication until each subscription ends. Servers may enforce their own limits.
- Session only. Keep Pi running. Closing, switching, reloading, a dropped connection or a failed stream ends subscriptions. Re-register if necessary, then subscribe again. Events during a gap can be lost. No durable queue or automatic replay.
- Stdio only. No HTTP, webhooks or separate MCP adapters. The server validates subscription arguments. Discovery runs on demand.
- Push relies on Pi's private request-id callback to match stream notifications. The bridge rejects unfamiliar versions or bundle layouts. Upgrade Pi only after checking compatibility.
- The bridge only shares the connection. Delivery still depends on how the server associates subscriptions with the caller.

## Development

No build step or runtime dependencies. Use Node.js 22.19+ and a supported npm Pi CLI on PATH.

```sh
npm test
npm run test:pi
```

The smoke test uses a temporary Pi profile, a loopback model fixture and a local stdio server. It checks installation, registration, a poll, streamed delivery, a follow-up, cancellation and removal. Set `PI_BIN` to an absolute Pi CLI path to select a specific build.
