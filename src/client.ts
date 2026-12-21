import { consumeSseStream } from "./transport.js";
import {
  compareBranches,
  createForkSnapshot,
  getSiblings,
  resolveActivePath,
  switchBranch,
  type BranchComparisonResult,
  type ForkSnapshotResult,
  type SiblingBranchInfo,
} from "./tree.js";
import type {
  ChatArtifactState,
  ChatAttachment,
  ChatEvent,
  ChatNode,
  ChatPart,
  ChatSendInput,
  ChatThread,
  ChatToolCallPart,
} from "./types.js";

export type ChatRunStatus = "idle" | "streaming" | "waiting_input" | "error";

export interface ChatEndpoints {
  send: string;
  resume?: string;
  cancel?: string;
  fork?: string;
  switchBranch?: string;
  streamUrl?: (channelId: string, afterSeq: number) => string;
}

export interface ChatClientOptions {
  threadId?: string;
  endpoints: ChatEndpoints;
  initialThread?: ChatThread | null;
  initialNodes?: ChatNode[];
  fetch?: typeof globalThis.fetch;
  getHeaders?: () => Promise<Record<string, string>> | Record<string, string>;
  /** Maximum automatic reconnect attempts on unexpected stream drops when a durable channel URL is active (default: 3). */
  maxReconnects?: number;
  onEvent?: (event: ChatEvent) => void;
  onError?: (error: Error) => void;
}

export interface ChatClientSnapshot {
  thread: ChatThread;
  nodes: ChatNode[];
  activePath: ChatNode[];
  status: ChatRunStatus;
  activeRunId: string | null;
  activeChannelId: string | null;
  activeStreamUrl: string | null;
  lastSeq: number;
  error: string | null;
  artifacts: Record<string, ChatArtifactState>;
  pendingSuspends: Array<{ nodeId: string; toolCall: ChatToolCallPart }>;
}

function makeId(prefix: string): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}_${crypto.randomUUID()}`;
  }
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class ChatClient {
  private thread: ChatThread;
  private nodes: ChatNode[] = [];
  private status: ChatRunStatus = "idle";
  private activeRunId: string | null = null;
  private activeChannelId: string | null = null;
  private activeStreamUrl: string | null = null;
  private lastSeq = 0;
  private error: string | null = null;
  private artifacts: Record<string, ChatArtifactState> = {};
  private abortController: AbortController | null = null;
  private streamingNodeId: string | null = null;
  private readonly listeners = new Set<(snap: ChatClientSnapshot) => void>();
  private readonly options: ChatClientOptions;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(options: ChatClientOptions) {
    this.options = options;
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.thread = options.initialThread ?? {
      id: options.threadId || makeId("thread"),
      activeLeafId: null,
    };
    if (Array.isArray(options.initialNodes)) {
      this.nodes = structuredClone(options.initialNodes);
      this.rebuildArtifactsFromNodes();
    }
  }

  public subscribe(listener: (snap: ChatClientSnapshot) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  public getState(): ChatClientSnapshot {
    const activePath = resolveActivePath(this.nodes, this.thread.activeLeafId);
    const pendingSuspends: Array<{ nodeId: string; toolCall: ChatToolCallPart }> = [];
    for (const node of activePath) {
      for (const p of node.parts) {
        if (p.type === "tool-call" && p.state === "waiting_input") {
          pendingSuspends.push({ nodeId: node.id, toolCall: p });
        }
      }
    }
    return {
      thread: this.thread,
      nodes: this.nodes,
      activePath,
      status: this.status,
      activeRunId: this.activeRunId,
      activeChannelId: this.activeChannelId,
      activeStreamUrl: this.activeStreamUrl,
      lastSeq: this.lastSeq,
      error: this.error,
      artifacts: { ...this.artifacts },
      pendingSuspends,
    };
  }

  public hydrate(thread: ChatThread, nodes: ChatNode[]): void {
    this.thread = structuredClone(thread);
    this.nodes = structuredClone(nodes);
    this.error = null;
    this.status = "idle";
    this.rebuildArtifactsFromNodes();
    this.emit();
  }

  public siblingsOf(nodeId: string): SiblingBranchInfo {
    return getSiblings(this.nodes, nodeId);
  }

  public compareBranches(leafIds: readonly string[]): BranchComparisonResult {
    return compareBranches(this.nodes, leafIds);
  }

  public async switchBranch(targetNodeId: string): Promise<ChatNode[]> {
    const next = switchBranch(this.nodes, targetNodeId);
    this.thread = { ...this.thread, activeLeafId: next.activeLeafId };
    this.emit();

    if (this.options.endpoints.switchBranch && next.activeLeafId) {
      try {
        const headers = await this.buildHeaders();
        await this.fetchImpl(this.options.endpoints.switchBranch, {
          method: "POST",
          headers: { "Content-Type": "application/json", ...headers },
          body: JSON.stringify({
            threadId: this.thread.id,
            activeLeafId: next.activeLeafId,
            targetNodeId,
          }),
        });
      } catch {
        // Local optimistic branch switch remains valid; server sync is best-effort
      }
    }
    return next.path;
  }

  public async forkThread(
    fromNodeId: string,
    opts?: { targetThreadId?: string; title?: string }
  ): Promise<{ thread: ChatThread; snapshot: ForkSnapshotResult; remote?: unknown }> {
    const targetThreadId = opts?.targetThreadId || makeId("thread");
    const snapshot = createForkSnapshot(this.nodes, fromNodeId, { targetThreadId });
    const forkedThread: ChatThread = {
      id: targetThreadId,
      activeLeafId: snapshot.activeLeafId,
      title: opts?.title || this.thread.title,
      forkedFrom: {
        threadId: this.thread.id,
        nodeId: fromNodeId,
        forkedAt: new Date().toISOString(),
      },
    };

    let remote: unknown;
    if (this.options.endpoints.fork) {
      const headers = await this.buildHeaders();
      const res = await this.fetchImpl(this.options.endpoints.fork, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...headers },
        body: JSON.stringify({
          sourceThreadId: this.thread.id,
          fromNodeId,
          targetThreadId,
          title: forkedThread.title,
        }),
      });
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(String((errBody as any)?.error || `Fork failed (HTTP ${res.status})`));
      }
      remote = await res.json().catch(() => ({}));
    }

    return { thread: forkedThread, snapshot, remote };
  }

  public async send(input: ChatSendInput): Promise<void> {
    const now = new Date().toISOString();
    const activePath = resolveActivePath(this.nodes, this.thread.activeLeafId);
    const parentId =
      input.parentId !== undefined
        ? input.parentId
        : activePath[activePath.length - 1]?.id ?? null;

    const parts: ChatPart[] = [];
    if (typeof input.text === "string" && input.text.length > 0) {
      parts.push({ type: "text", text: input.text });
    }
    for (const att of input.attachments || []) {
      parts.push({ type: "attachment", ...att });
    }

    const userNode: ChatNode = {
      id: makeId("node"),
      threadId: this.thread.id,
      parentId,
      role: "user",
      parts,
      actor: input.actor || { kind: "user" },
      status: "completed",
      metadata: input.metadata,
      createdAt: now,
      updatedAt: now,
    };

    const assistantNode: ChatNode = {
      id: makeId("node"),
      threadId: this.thread.id,
      parentId: userNode.id,
      role: "assistant",
      parts: [],
      actor: { kind: "assistant" },
      model: input.model,
      status: "streaming",
      createdAt: new Date(Date.now() + 1).toISOString(),
      updatedAt: new Date(Date.now() + 1).toISOString(),
    };

    this.nodes = [...this.nodes, userNode, assistantNode];
    this.thread = { ...this.thread, activeLeafId: assistantNode.id };
    this.streamingNodeId = assistantNode.id;
    this.status = "streaming";
    this.error = null;
    this.lastSeq = 0;
    this.emit();

    await this.executeStreamRequest(this.options.endpoints.send, {
      threadId: this.thread.id,
      parentId,
      userNode,
      assistantNodeId: assistantNode.id,
      message: input.text ?? "",
      attachments: input.attachments ?? [],
      model: input.model,
      metadata: input.metadata,
      ...(input.extra || {}),
    });
  }

  public async editAndRegenerate(
    userNodeId: string,
    newInput: Omit<ChatSendInput, "parentId">
  ): Promise<void> {
    const existing = this.nodes.find((n) => n.id === userNodeId);
    if (!existing) throw new Error(`Node "${userNodeId}" not found`);
    await this.send({ ...newInput, parentId: existing.parentId });
  }

  public async regenerate(
    assistantNodeId: string,
    opts?: { model?: string; extra?: Record<string, unknown> }
  ): Promise<void> {
    const existing = this.nodes.find((n) => n.id === assistantNodeId);
    if (!existing) throw new Error(`Node "${assistantNodeId}" not found`);
    const parentId = existing.parentId;
    const now = new Date().toISOString();
    const newAssistantNode: ChatNode = {
      id: makeId("node"),
      threadId: this.thread.id,
      parentId,
      role: "assistant",
      parts: [],
      actor: { kind: "assistant" },
      model: opts?.model ?? existing.model,
      status: "streaming",
      createdAt: now,
      updatedAt: now,
    };

    this.nodes = [...this.nodes, newAssistantNode];
    this.thread = { ...this.thread, activeLeafId: newAssistantNode.id };
    this.streamingNodeId = newAssistantNode.id;
    this.status = "streaming";
    this.error = null;
    this.lastSeq = 0;
    this.emit();

    await this.executeStreamRequest(this.options.endpoints.send, {
      threadId: this.thread.id,
      parentId,
      regenerateFromNodeId: assistantNodeId,
      assistantNodeId: newAssistantNode.id,
      model: opts?.model ?? existing.model,
      ...(opts?.extra || {}),
    });
  }

  public async submitToolResult(
    toolCallId: string,
    result: unknown,
    opts?: { nodeId?: string; isError?: boolean; extra?: Record<string, unknown> }
  ): Promise<void> {
    const resumeUrl = this.options.endpoints.resume || this.options.endpoints.send;
    let targetNodeId = opts?.nodeId;
    if (!targetNodeId) {
      const hit = this.nodes.find((n) =>
        n.parts.some((p) => p.type === "tool-call" && p.toolCallId === toolCallId)
      );
      targetNodeId = hit?.id;
    }

    if (targetNodeId) {
      this.patchToolCall(targetNodeId, toolCallId, {
        state: opts?.isError ? "error" : "completed",
        result,
      });
    }

    this.status = "streaming";
    this.error = null;
    this.emit();

    await this.executeStreamRequest(resumeUrl, {
      threadId: this.thread.id,
      runId: this.activeRunId,
      continuation: true,
      toolCallId,
      nodeId: targetNodeId,
      toolResult: result,
      isError: Boolean(opts?.isError),
      ...(opts?.extra || {}),
    });
  }

  public updateArtifact(artifact: ChatArtifactState, nodeId?: string): void {
    if (artifact.deleted) {
      delete this.artifacts[artifact.artifactId];
    } else {
      this.artifacts = { ...this.artifacts, [artifact.artifactId]: artifact };
    }
    if (nodeId) {
      this.upsertNodePart(nodeId, {
        type: "artifact",
        artifactId: artifact.artifactId,
        kind: artifact.kind,
        title: artifact.title,
        version: artifact.version,
        data: artifact.data,
        deleted: artifact.deleted,
      });
    }
    this.emit();
  }

  public async reconnect(streamUrlOrChannelId?: string, afterSeq?: number): Promise<void> {
    const seq = afterSeq ?? this.lastSeq;
    const url =
      streamUrlOrChannelId && streamUrlOrChannelId.includes("/")
        ? this.appendAfterSeq(streamUrlOrChannelId, seq)
        : streamUrlOrChannelId && this.options.endpoints.streamUrl
          ? this.options.endpoints.streamUrl(streamUrlOrChannelId, seq)
          : this.activeStreamUrl
            ? this.appendAfterSeq(this.activeStreamUrl, seq)
            : "";

    if (!url) throw new Error("No active streamUrl or streamUrl builder available to reconnect");
    this.status = "streaming";
    this.error = null;
    this.emit();
    await this.consumeResumableStreamUrl(url);
  }

  public async abort(): Promise<void> {
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    if (this.streamingNodeId) {
      this.patchNode(this.streamingNodeId, { status: "aborted" });
    }
    const runId = this.activeRunId;
    this.status = "idle";
    this.emit();

    if (this.options.endpoints.cancel && runId) {
      try {
        const headers = await this.buildHeaders();
        await this.fetchImpl(this.options.endpoints.cancel, {
          method: "POST",
          headers: { "Content-Type": "application/json", ...headers },
          body: JSON.stringify({ threadId: this.thread.id, runId }),
        });
      } catch {
        // ignore cancel network error
      }
    }
  }

  private async executeStreamRequest(url: string, body: Record<string, unknown>): Promise<void> {
    this.abortController?.abort();
    const ctrl = new AbortController();
    this.abortController = ctrl;

    try {
      const headers = await this.buildHeaders();
      const res = await this.fetchImpl(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "text/event-stream, application/json",
          ...headers,
        },
        body: JSON.stringify(body),
        signal: ctrl.signal,
      });

      if (!res.ok) {
        const errPayload = await res.json().catch(() => ({}));
        throw new Error(String((errPayload as any)?.error || `Request failed (HTTP ${res.status})`));
      }

      const contentType = res.headers.get("content-type") || "";
      if (contentType.includes("application/json")) {
        const handoff = (await res.json()) as {
          runId?: string;
          channelId?: string;
          streamUrl?: string;
          afterSeq?: number;
        };
        if (handoff.runId) this.activeRunId = handoff.runId;
        if (handoff.channelId) this.activeChannelId = handoff.channelId;
        const resolvedUrl =
          handoff.streamUrl ||
          (handoff.channelId && this.options.endpoints.streamUrl
            ? this.options.endpoints.streamUrl(handoff.channelId, handoff.afterSeq ?? 0)
            : "");
        if (!resolvedUrl) {
          throw new Error("Server returned JSON handoff without streamUrl");
        }
        this.activeStreamUrl = resolvedUrl;
        await this.consumeResumableStreamUrl(resolvedUrl);
        return;
      }

      if (!res.body) {
        throw new Error("Response body stream is empty");
      }

      await consumeSseStream(res.body, {
        signal: ctrl.signal,
        onEvent: (ev, seq) => this.handleEvent(ev, seq),
      });

      if (this.status === "streaming" && !ctrl.signal.aborted) {
        this.finalizeStreamingNode("completed");
      }
    } catch (err: any) {
      if (ctrl.signal.aborted) return;
      const msg = err instanceof Error ? err.message : String(err || "Stream failed");
      this.error = msg;
      this.status = "error";
      if (this.streamingNodeId) {
        this.patchNode(this.streamingNodeId, { status: "error", error: msg });
      }
      this.emit();
      this.options.onError?.(err instanceof Error ? err : new Error(msg));
    } finally {
      if (this.abortController === ctrl) {
        this.abortController = null;
      }
    }
  }

  private async consumeResumableStreamUrl(initialUrl: string): Promise<void> {
    const maxReconnects = this.options.maxReconnects ?? 3;
    let attempt = 0;

    while (true) {
      const ctrl = this.abortController || new AbortController();
      this.abortController = ctrl;
      const targetUrl = this.appendAfterSeq(initialUrl, this.lastSeq);
      try {
        const headers = await this.buildHeaders();
        const res = await this.fetchImpl(targetUrl, {
          method: "GET",
          headers: {
            Accept: "text/event-stream",
            ...(this.lastSeq > 0 ? { "Last-Event-ID": String(this.lastSeq) } : {}),
            ...headers,
          },
          signal: ctrl.signal,
        });
        if (!res.ok || !res.body) {
          throw new Error(`Stream connection failed (HTTP ${res.status})`);
        }
        await consumeSseStream(res.body, {
          signal: ctrl.signal,
          onEvent: (ev, seq) => this.handleEvent(ev, seq),
        });
        if (this.status !== "streaming" || ctrl.signal.aborted) return;
        // Stream ended cleanly without explicit done; mark completed
        this.finalizeStreamingNode("completed");
        return;
      } catch (err) {
        if (ctrl.signal.aborted) return;
        if (attempt >= maxReconnects) throw err;
        attempt += 1;
        await sleep(300 * Math.pow(2, attempt - 1));
      }
    }
  }

  private handleEvent(ev: ChatEvent, seq?: number): void {
    if (seq && seq <= this.lastSeq) return;
    if (seq && seq > this.lastSeq) this.lastSeq = seq;
    this.options.onEvent?.(ev);

    switch (ev.type) {
      case "run.started": {
        this.activeRunId = ev.runId;
        if (ev.channelId) this.activeChannelId = ev.channelId;
        if (ev.streamUrl) this.activeStreamUrl = ev.streamUrl;
        this.emit();
        break;
      }
      case "node.created": {
        const idx = this.nodes.findIndex((n) => n.id === ev.node.id);
        if (idx >= 0) {
          this.nodes = [...this.nodes.slice(0, idx), ev.node, ...this.nodes.slice(idx + 1)];
        } else {
          // If replacing optimistic assistant placeholder with server-assigned node ID
          if (
            ev.node.role === "assistant" &&
            this.streamingNodeId &&
            this.streamingNodeId !== ev.node.id &&
            this.nodes.some((n) => n.id === this.streamingNodeId && n.parts.length === 0)
          ) {
            this.nodes = this.nodes.map((n) => (n.id === this.streamingNodeId ? ev.node : n));
          } else {
            this.nodes = [...this.nodes, ev.node];
          }
        }
        if (ev.node.role === "assistant" || ev.node.status === "streaming") {
          this.streamingNodeId = ev.node.id;
          this.thread = { ...this.thread, activeLeafId: ev.node.id };
        }
        this.emit();
        break;
      }
      case "node.updated": {
        this.patchNode(ev.nodeId, ev.patch);
        this.emit();
        break;
      }
      case "text.delta":
      case "text-delta": {
        const delta = ev.textDelta ?? ev.delta ?? "";
        const targetId = ev.nodeId || this.streamingNodeId;
        if (delta && targetId) {
          this.appendTextPart(targetId, "text", delta);
          this.emit();
        }
        break;
      }
      case "thinking.delta":
      case "thinking-delta": {
        const delta = ev.thinkingDelta ?? ev.delta ?? "";
        const targetId = ev.nodeId || this.streamingNodeId;
        if (delta && targetId) {
          this.appendTextPart(targetId, "thinking", delta);
          this.emit();
        }
        break;
      }
      case "tool.call":
      case "tool-call": {
        const targetId = ev.nodeId || this.streamingNodeId;
        const call = ev.toolCall || {
          toolCallId: ev.toolCallId || makeId("tc"),
          toolName: ev.toolName || "",
          args: ev.args || {},
          lifecycle: ev.lifecycle || "server",
          thoughtSignature: ev.thoughtSignature,
        };
        if (targetId && call.toolName) {
          this.upsertNodePart(targetId, {
            type: "tool-call",
            toolCallId: call.toolCallId,
            toolName: call.toolName,
            args: call.args || {},
            lifecycle: call.lifecycle || "server",
            state: call.lifecycle === "suspend" ? "waiting_input" : "running",
            ...(call.thoughtSignature ? { thoughtSignature: call.thoughtSignature } : {}),
          });
          this.emit();
        }
        break;
      }
      case "tool.result": {
        const targetId = ev.nodeId || this.streamingNodeId;
        if (targetId) {
          this.patchToolCall(targetId, ev.toolCallId, {
            state: ev.isError ? "error" : "completed",
            result: ev.result,
            ...(ev.error ? { error: ev.error } : {}),
          });
          this.emit();
        }
        break;
      }
      case "tool.suspend": {
        this.activeRunId = ev.runId || this.activeRunId;
        this.status = "waiting_input";
        this.upsertNodePart(ev.nodeId || this.streamingNodeId || "", {
          type: "tool-call",
          toolCallId: ev.toolCallId,
          toolName: ev.toolName,
          args: ev.args || {},
          lifecycle: "suspend",
          state: "waiting_input",
        });
        if (ev.nodeId) {
          this.patchNode(ev.nodeId, { status: "waiting_input" });
        }
        this.emit();
        break;
      }
      case "artifact.patch": {
        this.updateArtifact(ev.artifact, ev.nodeId || this.streamingNodeId || undefined);
        break;
      }
      case "usage": {
        const targetId = ev.nodeId || this.streamingNodeId;
        if (targetId) {
          this.patchNode(targetId, { usage: ev.usage });
          this.emit();
        }
        break;
      }
      case "run.completed":
      case "done": {
        if (ev.type === "run.completed" && ev.activeLeafId) {
          this.thread = { ...this.thread, activeLeafId: ev.activeLeafId };
        }
        if (ev.usage && this.streamingNodeId) {
          this.patchNode(this.streamingNodeId, { usage: ev.usage });
        }
        this.finalizeStreamingNode("completed");
        break;
      }
      case "run.failed":
      case "error": {
        this.error = ev.error || "Stream error";
        this.status = "error";
        if (this.streamingNodeId) {
          this.patchNode(this.streamingNodeId, { status: "error", error: this.error });
        }
        this.emit();
        break;
      }
      case "run.aborted":
      case "cancelled": {
        this.finalizeStreamingNode("aborted");
        break;
      }
    }
  }

  private finalizeStreamingNode(nextStatus: "completed" | "aborted"): void {
    if (this.streamingNodeId) {
      this.patchNode(this.streamingNodeId, { status: nextStatus });
    }
    if (this.status !== "waiting_input") {
      this.status = "idle";
    }
    this.streamingNodeId = null;
    this.emit();
  }

  private patchNode(nodeId: string, patch: Partial<ChatNode>): void {
    const now = new Date().toISOString();
    this.nodes = this.nodes.map((n) =>
      n.id === nodeId ? { ...n, ...patch, updatedAt: now } : n
    );
  }

  private appendTextPart(nodeId: string, partType: "text" | "thinking", delta: string): void {
    const now = new Date().toISOString();
    this.nodes = this.nodes.map((n) => {
      if (n.id !== nodeId) return n;
      const parts = [...n.parts];
      const last = parts[parts.length - 1];
      if (last && last.type === partType) {
        parts[parts.length - 1] = { ...last, text: last.text + delta };
      } else {
        parts.push({ type: partType, text: delta });
      }
      return { ...n, parts, updatedAt: now };
    });
  }

  private upsertNodePart(nodeId: string, part: ChatPart): void {
    if (!nodeId) return;
    const now = new Date().toISOString();
    this.nodes = this.nodes.map((n) => {
      if (n.id !== nodeId) return n;
      const parts = [...n.parts];
      if (part.type === "tool-call") {
        const idx = parts.findIndex(
          (p) => p.type === "tool-call" && p.toolCallId === part.toolCallId
        );
        if (idx >= 0) parts[idx] = part;
        else parts.push(part);
      } else if (part.type === "artifact") {
        const idx = parts.findIndex(
          (p) => p.type === "artifact" && p.artifactId === part.artifactId
        );
        if (idx >= 0) parts[idx] = part;
        else parts.push(part);
      } else {
        parts.push(part);
      }
      return { ...n, parts, updatedAt: now };
    });
  }

  private patchToolCall(
    nodeId: string,
    toolCallId: string,
    patch: Partial<ChatToolCallPart>
  ): void {
    const now = new Date().toISOString();
    this.nodes = this.nodes.map((n) => {
      if (n.id !== nodeId) return n;
      const parts = n.parts.map((p) =>
        p.type === "tool-call" && p.toolCallId === toolCallId ? { ...p, ...patch } : p
      );
      return { ...n, parts, updatedAt: now };
    });
  }

  private rebuildArtifactsFromNodes(): void {
    const next: Record<string, ChatArtifactState> = {};
    for (const node of resolveActivePath(this.nodes, this.thread.activeLeafId)) {
      for (const p of node.parts) {
        if (p.type === "artifact") {
          if (p.deleted) delete next[p.artifactId];
          else {
            next[p.artifactId] = {
              artifactId: p.artifactId,
              kind: p.kind,
              title: p.title,
              version: p.version,
              data: p.data,
              updatedByNodeId: node.id,
            };
          }
        }
      }
    }
    this.artifacts = next;
  }

  private appendAfterSeq(rawUrl: string, afterSeq: number): string {
    if (!afterSeq || afterSeq <= 0) return rawUrl;
    const sep = rawUrl.includes("?") ? "&" : "?";
    if (/([?&])afterSeq=\d+/.test(rawUrl)) {
      return rawUrl.replace(/([?&])afterSeq=\d+/, `$1afterSeq=${afterSeq}`);
    }
    return `${rawUrl}${sep}afterSeq=${afterSeq}`;
  }

  private async buildHeaders(): Promise<Record<string, string>> {
    if (!this.options.getHeaders) return {};
    return (await this.options.getHeaders()) || {};
  }

  private emit(): void {
    const snap = this.getState();
    for (const cb of this.listeners) {
      try {
        cb(snap);
      } catch {
        // Isolate subscriber errors
      }
    }
  }
}
