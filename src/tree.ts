import type { ChatNode } from "./types.js";

export interface SiblingBranchInfo {
  siblings: ChatNode[];
  index: number;
  total: number;
}

export interface ForkSnapshotResult {
  nodes: ChatNode[];
  activeLeafId: string | null;
  idMap: Record<string, string>;
}

export interface BranchComparisonResult {
  commonPrefix: ChatNode[];
  branches: Array<{ leafId: string; nodes: ChatNode[] }>;
}

function compareNodeChronology(a: ChatNode, b: ChatNode): number {
  const ta = Date.parse(a.createdAt || "") || 0;
  const tb = Date.parse(b.createdAt || "") || 0;
  if (ta !== tb) return ta - tb;
  return a.id.localeCompare(b.id);
}

/**
 * Indexes nodes by ID and parentId for O(1) tree traversal.
 */
export function buildTreeIndex(nodes: readonly ChatNode[]): {
  byId: Map<string, ChatNode>;
  childrenByParent: Map<string, ChatNode[]>;
} {
  const byId = new Map<string, ChatNode>();
  const childrenByParent = new Map<string, ChatNode[]>();

  for (const node of nodes) {
    byId.set(node.id, node);
  }

  for (const node of nodes) {
    const key = node.parentId ?? "__root__";
    let list = childrenByParent.get(key);
    if (!list) {
      list = [];
      childrenByParent.set(key, list);
    }
    list.push(node);
  }

  for (const list of childrenByParent.values()) {
    list.sort(compareNodeChronology);
  }

  return { byId, childrenByParent };
}

/**
 * Resolves the active linear root->leaf conversation path for a given `activeLeafId`.
 * Falls back to the latest chronological leaf if `activeLeafId` is missing or null.
 */
export function resolveActivePath(
  nodes: readonly ChatNode[],
  activeLeafId?: string | null
): ChatNode[] {
  if (nodes.length === 0) return [];
  const { byId, childrenByParent } = buildTreeIndex(nodes);

  let leaf: ChatNode | undefined =
    activeLeafId && byId.has(activeLeafId) ? byId.get(activeLeafId) : undefined;

  if (!leaf) {
    const roots = childrenByParent.get("__root__") || [];
    if (roots.length > 0) {
      leaf = findDeepestLeaf(nodes, roots[roots.length - 1]!.id);
    } else {
      const sorted = [...nodes].sort(compareNodeChronology);
      leaf = sorted[sorted.length - 1];
    }
  }

  const path: ChatNode[] = [];
  const seen = new Set<string>();
  let cur: ChatNode | undefined = leaf;
  while (cur && !seen.has(cur.id)) {
    seen.add(cur.id);
    path.push(cur);
    cur = cur.parentId ? byId.get(cur.parentId) : undefined;
  }
  path.reverse();
  return path;
}

/**
 * Returns sorted sibling nodes sharing the exact same `parentId`, plus 0-based index (`< 1 / N >`).
 */
export function getSiblings(nodes: readonly ChatNode[], nodeId: string): SiblingBranchInfo {
  const { byId, childrenByParent } = buildTreeIndex(nodes);
  const target = byId.get(nodeId);
  if (!target) return { siblings: [], index: -1, total: 0 };
  const siblings = childrenByParent.get(target.parentId ?? "__root__") || [];
  const index = siblings.findIndex((s) => s.id === nodeId);
  return { siblings, index, total: siblings.length };
}

/**
 * Walks down from `startNodeId` following the latest child at each fork until a leaf is reached.
 */
export function findDeepestLeaf(
  nodes: readonly ChatNode[],
  startNodeId: string
): ChatNode | undefined {
  const { byId, childrenByParent } = buildTreeIndex(nodes);
  let cur = byId.get(startNodeId);
  if (!cur) return undefined;
  const seen = new Set<string>();
  while (cur && !seen.has(cur.id)) {
    seen.add(cur.id);
    const kids = childrenByParent.get(cur.id);
    if (!kids || kids.length === 0) break;
    cur = kids[kids.length - 1];
  }
  return cur;
}

/**
 * Switches to a sibling (or arbitrary branch node) and returns the new `activeLeafId` and resolved path.
 */
export function switchBranch(
  nodes: readonly ChatNode[],
  targetNodeId: string
): { activeLeafId: string | null; path: ChatNode[] } {
  const leaf = findDeepestLeaf(nodes, targetNodeId);
  const activeLeafId = leaf?.id ?? null;
  return {
    activeLeafId,
    path: resolveActivePath(nodes, activeLeafId),
  };
}

/**
 * Clones the exact ancestor chain up to `fromNodeId` into a standalone thread fork
 * with remapped `id` & `parentId` values and preserved `checkpointId`/metadata.
 */
export function createForkSnapshot(
  nodes: readonly ChatNode[],
  fromNodeId: string,
  opts?: {
    targetThreadId?: string;
    createId?: () => string;
  }
): ForkSnapshotResult {
  const chain = resolveActivePath(nodes, fromNodeId);
  const genId =
    opts?.createId ||
    (() =>
      typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
        ? `node_${crypto.randomUUID()}`
        : `node_${Math.random().toString(36).slice(2, 12)}`);

  const idMap: Record<string, string> = {};
  const cloned: ChatNode[] = [];
  let prevNewId: string | null = null;

  for (const node of chain) {
    const newId = genId();
    idMap[node.id] = newId;
    cloned.push({
      ...structuredClone(node),
      id: newId,
      threadId: opts?.targetThreadId ?? node.threadId,
      parentId: prevNewId,
    });
    prevNewId = newId;
  }

  return {
    nodes: cloned,
    activeLeafId: prevNewId,
    idMap,
  };
}

/**
 * Compares multiple leaf branches side-by-side by extracting their shared prefix
 * and each branch's diverging tail.
 */
export function compareBranches(
  nodes: readonly ChatNode[],
  leafIds: readonly string[]
): BranchComparisonResult {
  if (leafIds.length === 0) return { commonPrefix: [], branches: [] };
  const paths = leafIds.map((id) => resolveActivePath(nodes, id));
  const minLen = Math.min(...paths.map((p) => p.length));
  let sharedCount = 0;
  for (let i = 0; i < minLen; i++) {
    const candidateId = paths[0]![i]!.id;
    if (paths.every((p) => p[i]!.id === candidateId)) {
      sharedCount += 1;
    } else {
      break;
    }
  }
  return {
    commonPrefix: paths[0]!.slice(0, sharedCount),
    branches: leafIds.map((leafId, idx) => ({
      leafId,
      nodes: paths[idx]!.slice(sharedCount),
    })),
  };
}
