import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ChatClient, type ChatClientOptions, type ChatClientSnapshot } from "./client.js";
import type { ChatArtifactState, ChatNode, ChatSendInput, ChatThread } from "./types.js";

export type UseChatOptions = ChatClientOptions;

export interface UseChatReturn extends ChatClientSnapshot {
  client: ChatClient;
  send: (input: ChatSendInput) => Promise<void>;
  editAndRegenerate: (userNodeId: string, newInput: Omit<ChatSendInput, "parentId">) => Promise<void>;
  regenerate: (assistantNodeId: string, opts?: { model?: string; extra?: Record<string, unknown> }) => Promise<void>;
  switchBranch: (targetNodeId: string) => Promise<ChatNode[]>;
  forkThread: (fromNodeId: string, opts?: { targetThreadId?: string; title?: string }) => ReturnType<ChatClient["forkThread"]>;
  submitToolResult: (toolCallId: string, result: unknown, opts?: { nodeId?: string; isError?: boolean; extra?: Record<string, unknown> }) => Promise<void>;
  updateArtifact: (artifact: ChatArtifactState, nodeId?: string) => void;
  reconnect: (streamUrlOrChannelId?: string, afterSeq?: number) => Promise<void>;
  abort: () => Promise<void>;
  hydrate: (thread: ChatThread, nodes: ChatNode[]) => void;
  siblingsOf: (nodeId: string) => ReturnType<ChatClient["siblingsOf"]>;
  compareBranches: (leafIds: readonly string[]) => ReturnType<ChatClient["compareBranches"]>;
}

/**
 * Headless React binding for `@backant-app/chat-sdk`.
 * Zero CSS, zero opinionated UI — exposes reactive tree/DAG state, branching, fork, and resumable stream controls.
 */
export function useChat(options: UseChatOptions): UseChatReturn {
  const clientRef = useRef<ChatClient | null>(null);
  if (!clientRef.current) {
    clientRef.current = new ChatClient(options);
  }
  const client = clientRef.current;

  const [snapshot, setSnapshot] = useState<ChatClientSnapshot>(() => client.getState());

  useEffect(() => {
    setSnapshot(client.getState());
    return client.subscribe(setSnapshot);
  }, [client]);

  const send = useCallback((input: ChatSendInput) => client.send(input), [client]);
  const editAndRegenerate = useCallback(
    (userNodeId: string, newInput: Omit<ChatSendInput, "parentId">) =>
      client.editAndRegenerate(userNodeId, newInput),
    [client]
  );
  const regenerate = useCallback(
    (assistantNodeId: string, opts?: { model?: string; extra?: Record<string, unknown> }) =>
      client.regenerate(assistantNodeId, opts),
    [client]
  );
  const switchBranch = useCallback((targetNodeId: string) => client.switchBranch(targetNodeId), [client]);
  const forkThread = useCallback(
    (fromNodeId: string, opts?: { targetThreadId?: string; title?: string }) =>
      client.forkThread(fromNodeId, opts),
    [client]
  );
  const submitToolResult = useCallback(
    (toolCallId: string, result: unknown, opts?: { nodeId?: string; isError?: boolean; extra?: Record<string, unknown> }) =>
      client.submitToolResult(toolCallId, result, opts),
    [client]
  );
  const updateArtifact = useCallback(
    (artifact: ChatArtifactState, nodeId?: string) => client.updateArtifact(artifact, nodeId),
    [client]
  );
  const reconnect = useCallback(
    (streamUrlOrChannelId?: string, afterSeq?: number) => client.reconnect(streamUrlOrChannelId, afterSeq),
    [client]
  );
  const abort = useCallback(() => client.abort(), [client]);
  const hydrate = useCallback((thread: ChatThread, nodes: ChatNode[]) => client.hydrate(thread, nodes), [client]);
  const siblingsOf = useCallback((nodeId: string) => client.siblingsOf(nodeId), [client]);
  const compareBranches = useCallback((leafIds: readonly string[]) => client.compareBranches(leafIds), [client]);

  return useMemo(
    () => ({
      ...snapshot,
      client,
      send,
      editAndRegenerate,
      regenerate,
      switchBranch,
      forkThread,
      submitToolResult,
      updateArtifact,
      reconnect,
      abort,
      hydrate,
      siblingsOf,
      compareBranches,
    }),
    [
      snapshot,
      client,
      send,
      editAndRegenerate,
      regenerate,
      switchBranch,
      forkThread,
      submitToolResult,
      updateArtifact,
      reconnect,
      abort,
      hydrate,
      siblingsOf,
      compareBranches,
    ]
  );
}
