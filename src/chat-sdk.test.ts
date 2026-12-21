import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  ChatClient,
  compareBranches,
  createForkSnapshot,
  getSiblings,
  resolveActivePath,
  switchBranch,
  type ChatNode,
  type ChatThread,
} from "./index.js";
import { createChatEngine, type ChatStoreAdapter } from "./server.js";

function createMemoryStore(): ChatStoreAdapter & {
  threads: Map<string, ChatThread>;
  nodes: Map<string, ChatNode>;
} {
  const threads = new Map<string, ChatThread>();
  const nodes = new Map<string, ChatNode>();
  return {
    threads,
    nodes,
    async getThread(id) {
      return threads.get(id) ?? null;
    },
    async upsertThread(t) {
      threads.set(t.id, structuredClone(t));
      return structuredClone(t);
    },
    async listNodes(threadId) {
      return Array.from(nodes.values())
        .filter((n) => n.threadId === threadId)
        .map((n) => structuredClone(n));
    },
    async insertNode(node) {
      nodes.set(node.id, structuredClone(node));
      return structuredClone(node);
    },
    async updateNode(nodeId, patch) {
      const prev = nodes.get(nodeId);
      if (!prev) return null;
      const next = { ...prev, ...patch, updatedAt: new Date().toISOString() };
      nodes.set(nodeId, structuredClone(next));
      return structuredClone(next);
    },
  };
}

describe("@backant-app/chat-sdk Tree & DAG Engine", () => {
  it("navigates sibling branches, switches activeLeafId, compares models, and forks cleanly", () => {
    const t0 = "2026-12-21T09:00:00.000Z";
    const t1 = "2026-12-21T09:00:01.000Z";
    const t2 = "2026-12-21T09:00:02.000Z";
    const t3 = "2026-12-21T09:00:03.000Z";
    const nodes: ChatNode[] = [
      { id: "u1", threadId: "th1", parentId: null, role: "user", parts: [{ type: "text", text: "Merhaba" }], status: "completed", createdAt: t0, updatedAt: t0 },
      { id: "a1_v1", threadId: "th1", parentId: "u1", role: "assistant", model: "gemini-3.5-flash", parts: [{ type: "text", text: "Yanıt A" }], status: "completed", createdAt: t1, updatedAt: t1 },
      { id: "a1_v2", threadId: "th1", parentId: "u1", role: "assistant", model: "claude-sonnet", parts: [{ type: "text", text: "Yanıt B" }], status: "completed", createdAt: t2, updatedAt: t2 },
      { id: "u2_b", threadId: "th1", parentId: "a1_v2", role: "user", parts: [{ type: "text", text: "Detay ver" }], status: "completed", createdAt: t3, updatedAt: t3 },
    ];

    const sibs = getSiblings(nodes, "a1_v1");
    assert.equal(sibs.total, 2);
    assert.equal(sibs.index, 0);

    const switched = switchBranch(nodes, "a1_v2");
    assert.equal(switched.activeLeafId, "u2_b");
    assert.deepEqual(
      switched.path.map((n) => n.id),
      ["u1", "a1_v2", "u2_b"]
    );

    const cmp = compareBranches(nodes, ["a1_v1", "u2_b"]);
    assert.deepEqual(cmp.commonPrefix.map((n) => n.id), ["u1"]);
    assert.deepEqual(cmp.branches[0]?.nodes.map((n) => n.id), ["a1_v1"]);
    assert.deepEqual(cmp.branches[1]?.nodes.map((n) => n.id), ["a1_v2", "u2_b"]);

    const fork = createForkSnapshot(nodes, "u2_b", { targetThreadId: "th_fork_1" });
    assert.equal(fork.nodes.length, 3);
    assert.equal(fork.nodes[0]?.threadId, "th_fork_1");
    assert.equal(fork.nodes[0]?.parentId, null);
    assert.equal(fork.nodes[1]?.parentId, fork.nodes[0]?.id);
    assert.equal(fork.activeLeafId, fork.nodes[2]?.id);
    assert.deepEqual(
      resolveActivePath(fork.nodes, fork.activeLeafId).map((n) => (n.parts[0] as any).text),
      ["Merhaba", "Yanıt B", "Detay ver"]
    );
  });
});

describe("@backant-app/chat-sdk Server Engine + Client Resumable & Suspend Flow", () => {
  it("runs server tools, suspends for human input, resumes cleanly, and forks via ChatClient", async () => {
    const store = createMemoryStore();
    let callIdx = 0;
    const hookLog: string[] = [];

    const engine = createChatEngine({
      store,
      tools: [
        {
          name: "ask_choice",
          description: "Ask user a choice",
          lifecycle: "suspend",
          parameters: { type: "object", properties: { q: { type: "string" } } },
        },
      ],
      middlewares: [
        {
          beforeRun: () => {
            hookLog.push("beforeRun");
          },
          onComplete: () => {
            hookLog.push("onComplete");
          },
        },
      ],
      async streamText() {
        callIdx += 1;
        const enc = new TextEncoder();
        const stream = new ReadableStream<Uint8Array>({
          start(ctrl) {
            if (callIdx === 1) {
              ctrl.enqueue(
                enc.encode(
                  `data: ${JSON.stringify({
                    type: "tool-call",
                    toolCall: { toolCallId: "tc_1", toolName: "ask_choice", args: { q: "Hangi seviye?" }, thoughtSignature: "sig_1" },
                  })}\n\n`
                )
              );
              ctrl.enqueue(enc.encode(`data: ${JSON.stringify({ type: "done", finishReason: "tool-calls" })}\n\n`));
            } else {
              ctrl.enqueue(enc.encode(`data: ${JSON.stringify({ type: "text-delta", textDelta: "Harika, orta seviyeden başlıyoruz!" })}\n\n`));
              ctrl.enqueue(enc.encode(`data: ${JSON.stringify({ type: "done", finishReason: "stop" })}\n\n`));
            }
            ctrl.close();
          },
        });
        return { stream };
      },
    });

    const mockFetch: typeof globalThis.fetch = async (input, init) => {
      const url = String(input);
      const body = init?.body ? JSON.parse(String(init.body)) : {};
      if (url.endsWith("/chat/send") || url.endsWith("/chat/resume")) {
        const res = await engine.run(body);
        return res.toSSEResponse();
      }
      if (url.endsWith("/chat/fork")) {
        const res = await engine.forkThread(body);
        return new Response(JSON.stringify(res), { status: 200, headers: { "Content-Type": "application/json" } });
      }
      return new Response("Not found", { status: 404 });
    };

    const client = new ChatClient({
      threadId: "th_live_1",
      fetch: mockFetch,
      endpoints: {
        send: "https://mock.local/chat/send",
        resume: "https://mock.local/chat/resume",
        fork: "https://mock.local/chat/fork",
      },
    });

    await client.send({ text: "Bana soru sor" });
    let state = client.getState();
    assert.equal(state.status, "waiting_input");
    assert.equal(state.pendingSuspends.length, 1);
    assert.equal(state.pendingSuspends[0]?.toolCall.toolCallId, "tc_1");

    await client.submitToolResult("tc_1", { choice: "Orta" });
    state = client.getState();
    assert.equal(state.status, "idle");
    assert.ok(
      state.activePath.some((n) => n.parts.some((p) => p.type === "text" && p.text.includes("orta seviyeden başlıyoruz")))
    );
    assert.deepEqual(hookLog, ["beforeRun", "beforeRun", "onComplete"]);

    const leafId = state.thread.activeLeafId!;
    const forked = await client.forkThread(leafId, { title: "Kopya Sohbet" });
    assert.equal(forked.thread.forkedFrom?.threadId, "th_live_1");
    assert.equal((await store.listNodes(forked.thread.id)).length, state.activePath.length);
  });

  it("reconnects to a durable resumable channel with afterSeq and deduplicates frames", async () => {
    const enc = new TextEncoder();
    let requestCount = 0;
    const mockFetch: typeof globalThis.fetch = async (input) => {
      const url = String(input);
      requestCount += 1;
      if (url.endsWith("/chat/send")) {
        return new Response(
          JSON.stringify({ runId: "run_99", channelId: "ch_99", streamUrl: "https://mock.local/streams/ch_99/events" }),
          { status: 200, headers: { "Content-Type": "application/json" } }
        );
      }
      if (url.includes("/streams/ch_99/events")) {
        const afterMatch = /afterSeq=(\d+)/.exec(url);
        const afterSeq = afterMatch ? Number(afterMatch[1]) : 0;
        let pulledOnce = false;
        const stream = new ReadableStream<Uint8Array>({
          pull(ctrl) {
            if (afterSeq === 0) {
              if (!pulledOnce) {
                pulledOnce = true;
                ctrl.enqueue(enc.encode(`id: 1\nevent: text.delta\ndata: ${JSON.stringify({ seq: 1, type: "text.delta", textDelta: "Bir " })}\n\n`));
                return;
              }
              // Simulate premature stream drop right after seq 1 was read
              ctrl.error(new Error("Network dropped"));
              return;
            }
            // Resumed connection delivers seq 1 (dup), seq 2 + done
            ctrl.enqueue(enc.encode(`id: 1\nevent: text.delta\ndata: ${JSON.stringify({ seq: 1, type: "text.delta", textDelta: "Bir " })}\n\n`));
            ctrl.enqueue(enc.encode(`id: 2\nevent: text.delta\ndata: ${JSON.stringify({ seq: 2, type: "text.delta", textDelta: "iki" })}\n\n`));
            ctrl.enqueue(enc.encode(`id: 3\nevent: done\ndata: ${JSON.stringify({ seq: 3, type: "done" })}\n\n`));
            ctrl.close();
          },
        });
        return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      }
      return new Response("Not found", { status: 404 });
    };

    const client = new ChatClient({
      threadId: "th_resumable",
      fetch: mockFetch,
      endpoints: { send: "https://mock.local/chat/send" },
    });

    await client.send({ text: "Say" });
    const state = client.getState();
    assert.equal(requestCount, 3); // 1 POST handoff + 1 dropped stream + 1 resumed stream (?afterSeq=1)
    assert.equal(state.lastSeq, 3);
    assert.equal(state.status, "idle");
    const lastNode = state.activePath[state.activePath.length - 1]!;
    const text = lastNode.parts.filter((p) => p.type === "text").map((p: any) => p.text).join("");
    assert.equal(text, "Bir iki");
  });
});
