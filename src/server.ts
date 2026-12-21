import { consumeSseStream } from "./transport.js";
import { createForkSnapshot, resolveActivePath, switchBranch } from "./tree.js";
import type {
  ChatEvent,
  ChatNode,
  ChatPart,
  ChatThread,
  ChatToolCallPart,
  ChatToolLifecycle,
  ChatUsage,
} from "./types.js";

export interface ChatStoreAdapter {
  getThread(threadId: string): Promise<ChatThread | null>;
  upsertThread(thread: ChatThread): Promise<ChatThread>;
  listNodes(threadId: string): Promise<ChatNode[]>;
  insertNode(node: ChatNode): Promise<ChatNode>;
  updateNode(nodeId: string, patch: Partial<ChatNode>): Promise<ChatNode | null>;
}

export interface ChatStreamPublisher {
  publish(channelId: string, event: Record<string, unknown>, opts?: { ttlSeconds?: number }): Promise<unknown>;
  complete?(channelId: string, data?: Record<string, unknown>, opts?: { ttlSeconds?: number }): Promise<unknown>;
  fail?(channelId: string, error: string, opts?: { ttlSeconds?: number }): Promise<unknown>;
  createToken?(channelId: string, opts?: { ttlSeconds?: number }): Promise<{ token: string; eventsPath: string; replayPath: string }>;
}

export interface ChatServerTool<TArgs = Record<string, unknown>> {
  name: string;
  description?: string;
  parameters: Record<string, unknown>;
  lifecycle?: ChatToolLifecycle;
  execute?: (args: TArgs, ctx: { thread: ChatThread; node: ChatNode; runId: string }) => Promise<unknown> | unknown;
}

export interface ChatModelRequest {
  model: string | readonly string[];
  system?: string;
  messages: Array<Record<string, unknown>>;
  tools?: Array<{ name: string; description?: string; parameters: Record<string, unknown> }>;
  temperature?: number;
  maxTokens?: number;
  cache?: { key: string; ttlSeconds?: number };
  streamChannel?: { channelId: string; ttlSeconds?: number; completeOnDone?: boolean };
  signal?: AbortSignal;
}

export interface ChatMiddleware {
  beforeRun?: (ctx: { thread: ChatThread; path: ChatNode[]; req: ChatRunRequest }) => Promise<void> | void;
  beforeTool?: (ctx: { toolCall: ChatToolCallPart; thread: ChatThread; runId: string }) => Promise<void> | void;
  afterTool?: (ctx: { toolCall: ChatToolCallPart; result: unknown; thread: ChatThread; runId: string }) => Promise<void> | void;
  onComplete?: (ctx: { thread: ChatThread; assistantNode: ChatNode; usage?: ChatUsage; runId: string }) => Promise<void> | void;
  onError?: (ctx: { thread: ChatThread; error: Error; runId: string }) => Promise<void> | void;
}

export interface ChatRunRequest {
  threadId: string;
  parentId?: string | null;
  userNode?: ChatNode;
  assistantNodeId?: string;
  message?: string;
  continuation?: boolean;
  toolCallId?: string;
  toolResult?: unknown;
  isError?: boolean;
  model?: string | readonly string[];
  system?: string;
  maxTurns?: number;
  cache?: { key: string; ttlSeconds?: number };
  resumableChannelId?: string;
  extra?: Record<string, unknown>;
}

export interface ChatEngineConfig {
  store: ChatStoreAdapter;
  streamText: (req: ChatModelRequest) => Promise<{ stream: ReadableStream<Uint8Array> }>;
  streams?: ChatStreamPublisher;
  tools?: ChatServerTool[];
  middlewares?: ChatMiddleware[];
  defaultModel?: string | readonly string[];
  systemPrompt?: string;
  maxTurns?: number;
  contextAssembler?: (input: {
    thread: ChatThread;
    path: ChatNode[];
    req: ChatRunRequest;
  }) => Promise<Array<Record<string, unknown>>> | Array<Record<string, unknown>>;
}

function defaultContextAssembler(path: ChatNode[]): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  for (const node of path) {
    const content: Array<Record<string, unknown>> = [];
    const toolResults: Array<Record<string, unknown>> = [];
    for (const p of node.parts) {
      if (p.type === "text" && p.text) {
        content.push({ type: "text", text: p.text });
      } else if (p.type === "tool-call") {
        content.push({
          type: "tool-call",
          toolCallId: p.toolCallId,
          toolName: p.toolName,
          args: p.args,
          ...(p.thoughtSignature ? { thoughtSignature: p.thoughtSignature } : {}),
        });
        if (p.state === "completed" || p.state === "error") {
          toolResults.push({
            type: "tool-result",
            toolCallId: p.toolCallId,
            toolName: p.toolName,
            result: p.result ?? { ok: !p.error, error: p.error },
            ...(p.state === "error" ? { isError: true } : {}),
          });
        }
      } else if (p.type === "attachment" && p.assetId) {
        content.push({
          type: p.kind === "image" ? "image" : p.kind === "audio" ? "audio" : "file",
          assetId: p.assetId,
          mimeType: p.mimeType,
          filename: p.name,
        });
      }
    }
    if (content.length > 0) {
      out.push({
        role: node.role === "assistant" ? "assistant" : node.role === "system" ? "system" : "user",
        content,
      });
    }
    if (toolResults.length > 0) {
      out.push({ role: "tool", content: toolResults });
    }
  }
  return out;
}

function makeServerId(prefix: string): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}_${crypto.randomUUID()}`;
  }
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
}

/**
 * Composable, escape-hatch-friendly server chat engine for standalone/Node backends.
 */
export function createChatEngine(config: ChatEngineConfig) {
  const toolMap = new Map<string, ChatServerTool>();
  for (const t of config.tools || []) {
    toolMap.set(t.name, t);
  }

  return {
    async forkThread(params: {
      sourceThreadId: string;
      fromNodeId: string;
      targetThreadId?: string;
      title?: string;
    }): Promise<{ thread: ChatThread; nodes: ChatNode[] }> {
      const sourceThread = await config.store.getThread(params.sourceThreadId);
      const sourceNodes = await config.store.listNodes(params.sourceThreadId);
      const targetThreadId = params.targetThreadId || makeServerId("thread");
      const snap = createForkSnapshot(sourceNodes, params.fromNodeId, { targetThreadId });
      const forked = await config.store.upsertThread({
        id: targetThreadId,
        activeLeafId: snap.activeLeafId,
        title: params.title || sourceThread?.title,
        forkedFrom: {
          threadId: params.sourceThreadId,
          nodeId: params.fromNodeId,
          forkedAt: new Date().toISOString(),
        },
      });
      for (const n of snap.nodes) {
        await config.store.insertNode(n);
      }
      return { thread: forked, nodes: snap.nodes };
    },

    async switchBranch(threadId: string, targetNodeId: string): Promise<{ thread: ChatThread; path: ChatNode[] }> {
      const thread = (await config.store.getThread(threadId)) || { id: threadId, activeLeafId: null };
      const nodes = await config.store.listNodes(threadId);
      const res = switchBranch(nodes, targetNodeId);
      const updated = await config.store.upsertThread({ ...thread, activeLeafId: res.activeLeafId });
      return { thread: updated, path: res.path };
    },

    async run(req: ChatRunRequest, signal?: AbortSignal): Promise<{
      runId: string;
      channelId: string;
      stream: ReadableStream<Uint8Array>;
      toSSEResponse: (init?: { status?: number; headers?: Record<string, string> }) => Response;
    }> {
      const runId = makeServerId("run");
      const channelId = req.resumableChannelId || makeServerId("ch");
      let thread = (await config.store.getThread(req.threadId)) || {
        id: req.threadId,
        activeLeafId: null,
      };
      let allNodes = await config.store.listNodes(req.threadId);

      // Persist incoming user node OR apply suspend toolResult continuation
      let leafId = req.parentId !== undefined ? req.parentId : thread.activeLeafId;
      if (req.continuation && req.toolCallId) {
        const target = allNodes.find((n) =>
          n.parts.some((p) => p.type === "tool-call" && p.toolCallId === req.toolCallId)
        );
        if (target) {
          const nextParts = target.parts.map((p) =>
            p.type === "tool-call" && p.toolCallId === req.toolCallId
              ? {
                  ...p,
                  state: (req.isError ? "error" : "completed") as "error" | "completed",
                  result: req.toolResult,
                }
              : p
          );
          await config.store.updateNode(target.id, { parts: nextParts, status: "completed" });
          allNodes = await config.store.listNodes(req.threadId);
          leafId = target.id;
        }
      } else if (req.userNode || typeof req.message === "string") {
        const now = new Date().toISOString();
        const userNode: ChatNode = req.userNode
          ? { ...req.userNode, threadId: req.threadId, parentId: leafId ?? null, status: "completed" }
          : {
              id: makeServerId("node"),
              threadId: req.threadId,
              parentId: leafId ?? null,
              role: "user",
              parts: req.message ? [{ type: "text", text: req.message }] : [],
              actor: { kind: "user" },
              status: "completed",
              createdAt: now,
              updatedAt: now,
            };
        await config.store.insertNode(userNode);
        allNodes = [...allNodes, userNode];
        leafId = userNode.id;
      }

      const now = new Date().toISOString();
      const assistantNode: ChatNode = {
        id: req.assistantNodeId || makeServerId("node"),
        threadId: req.threadId,
        parentId: leafId ?? null,
        role: "assistant",
        parts: [],
        actor: { kind: "assistant" },
        model: typeof req.model === "string" ? req.model : undefined,
        status: "streaming",
        createdAt: now,
        updatedAt: now,
      };
      await config.store.insertNode(assistantNode);
      thread = await config.store.upsertThread({ ...thread, activeLeafId: assistantNode.id });
      allNodes = [...allNodes, assistantNode];

      const encoder = new TextEncoder();
      const stream = new ReadableStream<Uint8Array>({
        async start(controller) {
          const emit = (ev: ChatEvent) => {
            controller.enqueue(encoder.encode(`event: ${ev.type}\ndata: ${JSON.stringify(ev)}\n\n`));
            if (config.streams) {
              void config.streams.publish(channelId, ev as unknown as Record<string, unknown>).catch(() => {});
            }
          };

          try {
            emit({ type: "run.started", runId, threadId: thread.id, channelId });
            emit({ type: "node.created", node: assistantNode });

            const pathBeforeAssistant = resolveActivePath(allNodes, assistantNode.parentId);
            for (const mw of config.middlewares || []) {
              await mw.beforeRun?.({ thread, path: pathBeforeAssistant, req });
            }

            const maxTurns = req.maxTurns ?? config.maxTurns ?? 8;
            let turn = 0;
            let lastUsage: ChatUsage | undefined;
            const accumulatedParts: ChatPart[] = [];

            while (turn < maxTurns && !signal?.aborted) {
              turn += 1;
              const curPath = resolveActivePath(allNodes, assistantNode.id);
              const messages = config.contextAssembler
                ? await config.contextAssembler({ thread, path: curPath, req })
                : defaultContextAssembler(curPath);

              const modelRes = await config.streamText({
                model: req.model || config.defaultModel || "gemini/gemini-2.5-flash",
                system: req.system ?? config.systemPrompt,
                messages,
                tools: Array.from(toolMap.values()).map((t) => ({
                  name: t.name,
                  description: t.description,
                  parameters: t.parameters,
                })),
                cache: req.cache,
                signal,
              });

              const pendingToolCalls: ChatToolCallPart[] = [];
              await consumeSseStream(modelRes.stream, {
                signal,
                onEvent: (ev) => {
                  if (ev.type === "text-delta" || ev.type === "text.delta") {
                    const delta = ev.textDelta ?? ev.delta ?? "";
                    if (!delta) return;
                    const last = accumulatedParts[accumulatedParts.length - 1];
                    if (last && last.type === "text") last.text += delta;
                    else accumulatedParts.push({ type: "text", text: delta });
                    emit({ type: "text.delta", nodeId: assistantNode.id, textDelta: delta });
                  } else if (ev.type === "thinking-delta" || ev.type === "thinking.delta") {
                    const delta = ev.thinkingDelta ?? ev.delta ?? "";
                    if (!delta) return;
                    const last = accumulatedParts[accumulatedParts.length - 1];
                    if (last && last.type === "thinking") last.text += delta;
                    else accumulatedParts.push({ type: "thinking", text: delta });
                    emit({ type: "thinking.delta", nodeId: assistantNode.id, thinkingDelta: delta });
                  } else if (ev.type === "tool-call" || ev.type === "tool.call") {
                    const rawTc = ev.toolCall || {
                      toolCallId: ev.toolCallId || makeServerId("tc"),
                      toolName: ev.toolName || "",
                      args: ev.args || {},
                      thoughtSignature: ev.thoughtSignature,
                    };
                    const def = toolMap.get(rawTc.toolName);
                    const lifecycle = def?.lifecycle || "server";
                    const tcPart: ChatToolCallPart = {
                      type: "tool-call",
                      toolCallId: rawTc.toolCallId,
                      toolName: rawTc.toolName,
                      args: rawTc.args || {},
                      lifecycle,
                      state: lifecycle === "suspend" ? "waiting_input" : "running",
                      ...(rawTc.thoughtSignature ? { thoughtSignature: rawTc.thoughtSignature } : {}),
                    };
                    accumulatedParts.push(tcPart);
                    pendingToolCalls.push(tcPart);
                    emit({
                      type: "tool.call",
                      nodeId: assistantNode.id,
                      toolCall: tcPart,
                    });
                  } else if (ev.type === "usage" && ev.usage) {
                    lastUsage = ev.usage;
                  }
                },
              });

              await config.store.updateNode(assistantNode.id, { parts: accumulatedParts });

              if (pendingToolCalls.length === 0) {
                break;
              }

              let suspended = false;
              for (const tc of pendingToolCalls) {
                const def = toolMap.get(tc.toolName);
                for (const mw of config.middlewares || []) {
                  await mw.beforeTool?.({ toolCall: tc, thread, runId });
                }
                if (tc.lifecycle === "suspend" || !def?.execute) {
                  suspended = true;
                  await config.store.updateNode(assistantNode.id, {
                    parts: accumulatedParts,
                    status: "waiting_input",
                  });
                  emit({
                    type: "tool.suspend",
                    runId,
                    nodeId: assistantNode.id,
                    toolCallId: tc.toolCallId,
                    toolName: tc.toolName,
                    args: tc.args,
                  });
                  continue;
                }
                try {
                  const result = await def.execute(tc.args, { thread, node: assistantNode, runId });
                  tc.state = "completed";
                  tc.result = result;
                  for (const mw of config.middlewares || []) {
                    await mw.afterTool?.({ toolCall: tc, result, thread, runId });
                  }
                  emit({
                    type: "tool.result",
                    nodeId: assistantNode.id,
                    toolCallId: tc.toolCallId,
                    toolName: tc.toolName,
                    result,
                  });
                } catch (toolErr: any) {
                  tc.state = "error";
                  tc.error = toolErr?.message || "Tool execution failed";
                  emit({
                    type: "tool.result",
                    nodeId: assistantNode.id,
                    toolCallId: tc.toolCallId,
                    toolName: tc.toolName,
                    result: { ok: false, error: tc.error },
                    isError: true,
                    error: tc.error,
                  });
                }
              }

              await config.store.updateNode(assistantNode.id, {
                parts: accumulatedParts,
                status: suspended ? "waiting_input" : "streaming",
              });
              allNodes = await config.store.listNodes(req.threadId);
              if (suspended) {
                controller.close();
                return;
              }
            }

            const finalNode =
              (await config.store.updateNode(assistantNode.id, {
                parts: accumulatedParts,
                status: signal?.aborted ? "aborted" : "completed",
                usage: lastUsage,
              })) || { ...assistantNode, parts: accumulatedParts, status: "completed", usage: lastUsage };

            for (const mw of config.middlewares || []) {
              await mw.onComplete?.({ thread, assistantNode: finalNode, usage: lastUsage, runId });
            }

            emit({
              type: "run.completed",
              runId,
              activeLeafId: finalNode.id,
              usage: lastUsage,
            });
            if (config.streams?.complete) {
              void config.streams.complete(channelId, { runId, activeLeafId: finalNode.id }).catch(() => {});
            }
          } catch (err: any) {
            const errorObj = err instanceof Error ? err : new Error(String(err || "Chat run failed"));
            await config.store.updateNode(assistantNode.id, {
              status: "error",
              error: errorObj.message,
            });
            for (const mw of config.middlewares || []) {
              await mw.onError?.({ thread, error: errorObj, runId });
            }
            emit({ type: "run.failed", runId, error: errorObj.message });
            if (config.streams?.fail) {
              void config.streams.fail(channelId, errorObj.message).catch(() => {});
            }
          } finally {
            try {
              controller.close();
            } catch {
              // ignore
            }
          }
        },
      });

      return {
        runId,
        channelId,
        stream,
        toSSEResponse(init?: { status?: number; headers?: Record<string, string> }) {
          return new Response(stream, {
            status: init?.status ?? 200,
            headers: {
              "Content-Type": "text/event-stream; charset=utf-8",
              "Cache-Control": "no-cache, no-transform",
              Connection: "keep-alive",
              ...(init?.headers || {}),
            },
          });
        },
      };
    },
  };
}
