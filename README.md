# @backant-app/chat-sdk

Headless, framework-agnostic AI chat & agent SDK for Backant applications and standalone TypeScript backends.

## Features

- **Immutable Message Tree / DAG (`src/tree.ts`):** Native `< 1/3 >` branching on any node, edit & regenerate, multi-model side-by-side branch comparison, and zero-loss cross-thread **Forking**.
- **Durable Resumable Streams (`src/transport.ts`):** Tracks `runId` + monotonic `seq`, replays missed tokens from `?afterSeq=` / `Last-Event-ID` on refresh (F5) or mobile reconnect without losing a word.
- **3 First-Class Tool Lifecycles (`server`, `suspend`, `artifact`):** Clean human-in-the-loop pause/resume (`submitToolResult`) and bidirectional stateful canvas/artifact sync (`artifact.patch`).
- **Composable Server Engine (`@backant-app/chat-sdk/server`):** Pluggable `StoreAdapter`, `ContextAssembler`, `Middleware[]`, and full escape hatches — zero lock-in.
- **Zero-CSS React Hook (`@backant-app/chat-sdk/react`):** `useChat()` exposes reactive tree state, sibling navigation, fork helpers, and optimistic updates; 100% BYO UI.
