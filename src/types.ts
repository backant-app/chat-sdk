export type ChatRole = "system" | "user" | "assistant" | "tool";

export type ChatNodeStatus =
  | "pending"
  | "streaming"
  | "waiting_input"
  | "completed"
  | "error"
  | "aborted";

export type ChatToolLifecycle = "server" | "suspend" | "artifact";

export type ChatToolCallState =
  | "pending"
  | "running"
  | "waiting_input"
  | "completed"
  | "error";

export interface ChatActor {
  kind: "user" | "assistant" | "agent" | "system" | "tool";
  id?: string;
  name?: string;
  role?: string;
  avatarUrl?: string;
  metadata?: Record<string, unknown>;
}

export interface ChatAttachment {
  assetId?: string;
  url?: string;
  name?: string;
  mimeType?: string;
  size?: number;
  kind?: "image" | "audio" | "file";
}

export interface ChatTextPart {
  type: "text";
  text: string;
}

export interface ChatThinkingPart {
  type: "thinking";
  text: string;
}

export interface ChatAttachmentPart extends ChatAttachment {
  type: "attachment";
}

export interface ChatToolCallPart {
  type: "tool-call";
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
  lifecycle: ChatToolLifecycle;
  state: ChatToolCallState;
  result?: unknown;
  error?: string;
  thoughtSignature?: string;
}

export interface ChatArtifactPart {
  type: "artifact";
  artifactId: string;
  kind: string;
  title?: string;
  version: number;
  data: Record<string, unknown>;
  deleted?: boolean;
}

export type ChatPart =
  | ChatTextPart
  | ChatThinkingPart
  | ChatAttachmentPart
  | ChatToolCallPart
  | ChatArtifactPart;

export interface ChatUsage {
  provider?: string;
  modelUsed?: string;
  promptTokens: number;
  cachedTokens: number;
  thinkingTokens: number;
  completionTokens: number;
  totalTokens: number;
  costUsd?: number;
  latencyMs?: number;
  cacheHit?: boolean;
}

export interface ChatNode {
  id: string;
  threadId: string;
  parentId: string | null;
  role: ChatRole;
  parts: ChatPart[];
  actor?: ChatActor;
  model?: string;
  status: ChatNodeStatus;
  checkpointId?: string;
  usage?: ChatUsage;
  error?: string;
  metadata?: Record<string, unknown>;
  createdAt: string;
  updatedAt: string;
}

export interface ChatThreadForkOrigin {
  threadId: string;
  nodeId: string;
  forkedAt: string;
}

export interface ChatThread {
  id: string;
  activeLeafId: string | null;
  forkedFrom?: ChatThreadForkOrigin | null;
  title?: string;
  metadata?: Record<string, unknown>;
  createdAt?: string;
  updatedAt?: string;
}

export interface ChatArtifactState {
  artifactId: string;
  kind: string;
  title?: string;
  version: number;
  data: Record<string, unknown>;
  updatedByNodeId?: string;
  deleted?: boolean;
}

export type ChatEvent =
  | {
      seq?: number;
      type: "run.started";
      runId: string;
      threadId: string;
      channelId?: string;
      streamUrl?: string;
      afterSeq?: number;
    }
  | { seq?: number; type: "node.created"; node: ChatNode }
  | { seq?: number; type: "node.updated"; nodeId: string; patch: Partial<ChatNode> }
  | { seq?: number; type: "text.delta" | "text-delta"; nodeId?: string; textDelta?: string; delta?: string }
  | { seq?: number; type: "thinking.delta" | "thinking-delta"; nodeId?: string; thinkingDelta?: string; delta?: string }
  | {
      seq?: number;
      type: "tool.call" | "tool-call";
      nodeId?: string;
      toolCall?: {
        toolCallId: string;
        toolName: string;
        args: Record<string, unknown>;
        lifecycle?: ChatToolLifecycle;
        thoughtSignature?: string;
      };
      toolCallId?: string;
      toolName?: string;
      args?: Record<string, unknown>;
      lifecycle?: ChatToolLifecycle;
      thoughtSignature?: string;
    }
  | {
      seq?: number;
      type: "tool.result";
      nodeId?: string;
      toolCallId: string;
      toolName: string;
      result: unknown;
      isError?: boolean;
      error?: string;
    }
  | {
      seq?: number;
      type: "tool.suspend";
      runId: string;
      nodeId: string;
      toolCallId: string;
      toolName: string;
      args: Record<string, unknown>;
      prompt?: string;
    }
  | {
      seq?: number;
      type: "artifact.patch";
      nodeId?: string;
      artifact: ChatArtifactState;
    }
  | { seq?: number; type: "usage"; nodeId?: string; usage: ChatUsage }
  | {
      seq?: number;
      type: "run.completed" | "done";
      runId?: string;
      activeLeafId?: string;
      usage?: ChatUsage;
      finishReason?: string;
    }
  | { seq?: number; type: "run.failed" | "error"; runId?: string; error: string; code?: string }
  | { seq?: number; type: "run.aborted" | "cancelled"; runId?: string };

export interface ChatSendInput {
  text?: string;
  attachments?: ChatAttachment[];
  parentId?: string | null;
  model?: string;
  actor?: ChatActor;
  metadata?: Record<string, unknown>;
  extra?: Record<string, unknown>;
}
