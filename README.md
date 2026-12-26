# @backant-app/chat-sdk

Headless, framework-agnostic AI chat & agent SDK for Backant applications and standalone TypeScript backends.

- **Documentation:** https://backant.app/docs/sdks.html#chat-sdk
- **Repository:** https://github.com/backant-app/chat-sdk

## Features

- **Immutable Message Tree / DAG:** Native `< 1/3 >` branching on any node, edit & regenerate, multi-model side-by-side branch comparison (`compareBranches`), and zero-loss cross-thread **Forking** (`forkThread`, `createForkSnapshot`).
- **Durable Resumable Streams:** Tracks `runId` + monotonic `seq`, replays missed tokens from `?afterSeq=` / `Last-Event-ID` on refresh (F5) or mobile reconnect without losing a word.
- **3 First-Class Tool Lifecycles (`server`, `suspend`, `artifact`):** Clean human-in-the-loop pause/resume (`submitToolResult`) and bidirectional stateful canvas/artifact sync (`artifact.patch` / `updateArtifact`).
- **Composable Server Engine (`@backant-app/chat-sdk/server`):** Pluggable `ChatStoreAdapter`, `contextAssembler`, `ChatMiddleware[]`, and full escape hatches — zero lock-in.
- **Zero-CSS React Hook (`@backant-app/chat-sdk/react`):** `useChat()` exposes reactive tree state, sibling navigation, fork helpers, and optimistic updates; 100% BYO UI.

## Installation

```bash
npm install @backant-app/chat-sdk
```

### Subpath Exports

| Entrypoint | Purpose |
|---|---|
| `@backant-app/chat-sdk` | Core `ChatClient`, `ChatEvent` / `ChatNode` / `ChatThread` types, pure DAG tree helpers, and `consumeSseStream` |
| `@backant-app/chat-sdk/react` | Headless `useChat(options)` React hook |
| `@backant-app/chat-sdk/server` | Composable `createChatEngine(config)` for Backant Actions and Node.js/Express backends |

---

## Backend Integration (`@backant-app/chat-sdk/server` + Backant Contract v2)

Pair `createChatEngine` with Backant's `ctx.services.ai.streamText` and Redis-backed resumable stream channels (`ctx.services.streams`):

```ts
// routes/chat/action.ts
import { createChatEngine, type ChatStoreAdapter } from "@backant-app/chat-sdk/server";

export default async function (ctx) {
  const body = ctx.req.body || {};

  const store: ChatStoreAdapter = {
    async getThread(threadId) {
      return await ctx.models.ChatThread.findOneById(threadId);
    },
    async upsertThread(thread) {
      const existing = await ctx.models.ChatThread.findOneById(thread.id);
      if (existing) {
        const res = await ctx.models.ChatThread.updateOne({ id: thread.id }, thread);
        return res.data;
      }
      const res = await ctx.models.ChatThread.create(thread);
      return res.data;
    },
    async listNodes(threadId) {
      return await ctx.models.ChatNode.find({ threadId }, { sort: { createdAt: 1 } });
    },
    async insertNode(node) {
      const res = await ctx.models.ChatNode.create(node);
      return res.data;
    },
    async updateNode(nodeId, patch) {
      const res = await ctx.models.ChatNode.updateOne({ id: nodeId }, patch);
      return res.data ?? null;
    },
  };

  const engine = createChatEngine({
    store,
    defaultModel: ["gemini/gemini-2.5-flash", "openai/gpt-4o-mini"],
    systemPrompt: "You are a helpful assistant.",
    streams: ctx.services.streams,
    streamText: (req) => ctx.services.ai.streamText(req),
    tools: [
      {
        name: "confirm_action",
        description: "Ask the user for explicit confirmation before proceeding.",
        lifecycle: "suspend",
        parameters: {
          type: "object",
          properties: { summary: { type: "string" } },
          required: ["summary"],
        },
      },
    ],
  });

  const run = await engine.run(body, ctx.signal);
  return run.toSSEResponse();
}
```

> **Resumable Streams:** When `streams: ctx.services.streams` is passed to `createChatEngine`, the client receives a `channelId` and can reconnect to `GET /:serverId/:env/streams/:channelId/events?afterSeq=<n>` after page refresh or network drop.

---

## React Hook (`@backant-app/chat-sdk/react`)

```tsx
import { useChat } from "@backant-app/chat-sdk/react";

export function ChatPanel({ threadId, serverId }: { threadId: string; serverId: string }) {
  const baseUrl = `https://api.backant.app/${serverId}/dev`;

  const {
    activePath,
    status,
    pendingSuspends,
    artifacts,
    send,
    editAndRegenerate,
    regenerate,
    switchBranch,
    siblingsOf,
    forkThread,
    submitToolResult,
    abort,
  } = useChat({
    threadId,
    endpoints: {
      send: `${baseUrl}/chat`,
      streamUrl: (channelId, afterSeq) =>
        `${baseUrl}/streams/${channelId}/events?afterSeq=${afterSeq}`,
    },
  });

  return (
    <div>
      {activePath.map((node) => {
        const sibs = siblingsOf(node.id);
        return (
          <div key={node.id}>
            <strong>{node.role}</strong>
            {node.parts.map((part, i) =>
              part.type === "text" ? <p key={i}>{part.text}</p> : null
            )}
            {sibs.total > 1 && (
              <div>
                <button onClick={() => sibs.prevId && switchBranch(sibs.prevId)}>Prev</button>
                <span>{sibs.index + 1} / {sibs.total}</span>
                <button onClick={() => sibs.nextId && switchBranch(sibs.nextId)}>Next</button>
              </div>
            )}
            {node.role === "assistant" && (
              <button onClick={() => regenerate(node.id)}>Regenerate</button>
            )}
            <button onClick={() => forkThread(node.id, { title: "Forked branch" })}>
              Fork
            </button>
          </div>
        );
      })}

      {pendingSuspends.map(({ toolCall }) => (
        <div key={toolCall.toolCallId}>
          <span>Tool paused: {toolCall.toolName}</span>
          <button onClick={() => submitToolResult(toolCall.toolCallId, { approved: true })}>
            Approve
          </button>
        </div>
      ))}

      {status === "streaming" ? (
        <button onClick={() => abort()}>Stop</button>
      ) : (
        <button onClick={() => send({ text: "Hello!" })}>Send</button>
      )}
    </div>
  );
}
```

---

## Pure Tree / DAG Helpers & Vanilla Client (`@backant-app/chat-sdk`)

Use `ChatClient` directly in non-React apps (Vue, Svelte, Vanilla TS) or import the pure DAG functions:

```ts
import {
  ChatClient,
  resolveActivePath,
  getSiblings,
  switchBranch,
  createForkSnapshot,
  compareBranches,
  consumeSseStream,
} from "@backant-app/chat-sdk";
```

- `resolveActivePath(nodes, activeLeafId)` — returns the linear root-to-leaf `ChatNode[]` for the active branch.
- `getSiblings(nodes, nodeId)` — returns `{ siblingIds, index, total, prevId, nextId }`.
- `switchBranch(nodes, targetNodeId)` — resolves the deepest leaf under `targetNodeId` and returns `{ activeLeafId, path }`.
- `createForkSnapshot(nodes, fromNodeId, { targetThreadId })` — extracts a clean, re-parented branch snapshot for a new thread.
- `compareBranches(nodes, leafIds)` — compares multiple branch leaves side-by-side (`model`, `usage`, `text`).

## License

MIT
