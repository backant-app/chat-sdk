import type { ChatEvent } from "./types.js";

export interface SseReadCallbacks {
  onEvent: (event: ChatEvent, seq?: number) => void;
  signal?: AbortSignal;
}

/**
 * Consumes a standard UTF-8 SSE `ReadableStream<Uint8Array>` supporting `\n\n` and `\r\n\r\n`
 * frame delimiters, `id:` sequence numbers, `event:` names, and multi-line `data:` payloads.
 */
export async function consumeSseStream(
  stream: ReadableStream<Uint8Array>,
  callbacks: SseReadCallbacks
): Promise<{ lastSeq: number }> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let lastSeq = 0;

  const processFrame = (rawFrame: string) => {
    const lines = rawFrame.split(/\r?\n/);
    let eventName = "";
    let frameIdSeq = 0;
    const dataLines: string[] = [];

    for (const line of lines) {
      if (!line || line.startsWith(":")) continue;
      if (line.startsWith("id:")) {
        const parsed = Number(line.slice(3).trim());
        if (Number.isFinite(parsed) && parsed > 0) frameIdSeq = parsed;
      } else if (line.startsWith("event:")) {
        eventName = line.slice(6).trim();
      } else if (line.startsWith("data:")) {
        dataLines.push(line.slice(5).trimStart());
      }
    }

    if (dataLines.length === 0) return;
    const rawData = dataLines.join("\n").trim();
    if (!rawData || rawData === "[DONE]") return;

    let parsed: Record<string, any>;
    try {
      parsed = JSON.parse(rawData);
    } catch {
      return;
    }

    const seq =
      typeof parsed.seq === "number" && Number.isFinite(parsed.seq)
        ? parsed.seq
        : frameIdSeq || undefined;
    if (seq && seq > lastSeq) lastSeq = seq;

    const eventType =
      typeof parsed.type === "string" && parsed.type.trim()
        ? parsed.type.trim()
        : eventName || "message";

    callbacks.onEvent({ ...parsed, type: eventType, ...(seq ? { seq } : {}) } as ChatEvent, seq);
  };

  try {
    while (true) {
      if (callbacks.signal?.aborted) break;
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop() || "";
      for (const frame of frames) {
        processFrame(frame);
      }
    }
    if (buffer.trim()) {
      processFrame(buffer);
    }
  } finally {
    try {
      reader.releaseLock();
    } catch {
      // ignore
    }
  }

  return { lastSeq };
}
