export interface ValidationResult {
  valid: boolean;
  errors: string[];
  table_yaml: string;
  graph_yaml: string;
}

export interface BuildEvent {
  event: string;
  graph?: string;
  detail?: string;
  errors?: string[];
}

export interface StreamBuildHandlers {
  onLine: (line: string, parsed: BuildEvent | null) => void;
  onError: (message: string) => void;
}

export type FetchLike = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

export function formatErrorMessage(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

export function parseNdjsonLine(line: string): BuildEvent | null {
  try {
    const parsed: unknown = JSON.parse(line);
    if (parsed !== null && typeof parsed === "object" && "event" in parsed) {
      return parsed as BuildEvent;
    }
  } catch {
    // Preserve raw line rendering when a chunk is not a JSON event object.
  }
  return null;
}

export function formatBuildError(parsed: BuildEvent | null, fallbackStatus?: number): string | null {
  if (parsed?.event === "error") {
    if (parsed.detail) return parsed.detail;
    if (parsed.errors && parsed.errors.length > 0) return parsed.errors.join("; ");
    return "Build failed.";
  }
  if (fallbackStatus !== undefined && fallbackStatus >= 400) {
    return `Build failed with HTTP ${fallbackStatus}.`;
  }
  return null;
}

export async function readNdjsonLines(
  body: ReadableStream<Uint8Array>,
  onLine: (line: string) => void,
): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let remainder = "";

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      remainder += decoder.decode(value, { stream: true });
      const parts = remainder.split("\n");
      remainder = parts.pop() ?? "";
      for (const part of parts) {
        const trimmed = part.trim();
        if (trimmed) onLine(trimmed);
      }
    }
    remainder += decoder.decode();
    const tail = remainder.trim();
    if (tail) onLine(tail);
  } finally {
    reader.releaseLock();
  }
}

export async function validateConfig(
  payload: unknown,
  fetchImpl: FetchLike = fetch,
): Promise<{ data?: ValidationResult; error?: string }> {
  try {
    const res = await fetchImpl("/api/validate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const text = await res.text();
    let parsed: unknown = null;
    if (text.trim()) {
      try {
        parsed = JSON.parse(text);
      } catch {
        return {
          error: res.ok
            ? "Invalid JSON response from validation server."
            : `Validation request failed (HTTP ${res.status}).`,
        };
      }
    }
    if (!res.ok) {
      const detail =
        parsed !== null && typeof parsed === "object" && "detail" in parsed
          ? String((parsed as { detail: unknown }).detail)
          : `HTTP ${res.status} ${res.statusText}`.trim();
      return { error: `Validation request failed: ${detail}` };
    }
    if (parsed === null || typeof parsed !== "object" || typeof (parsed as ValidationResult).valid !== "boolean") {
      return { error: "Unexpected validation response shape." };
    }
    return { data: parsed as ValidationResult };
  } catch (err) {
    return { error: `Validation request failed: ${formatErrorMessage(err)}` };
  }
}

export async function streamBuild(
  payload: unknown,
  handlers: StreamBuildHandlers,
  fetchImpl: FetchLike = fetch,
): Promise<void> {
  let res: Response;
  try {
    res = await fetchImpl("/api/build", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
  } catch (err) {
    handlers.onError(`Build request failed: ${formatErrorMessage(err)}`);
    return;
  }

  let sawErrorEvent = false;
  if (res.body) {
    try {
      await readNdjsonLines(res.body, (line) => {
        const parsed = parseNdjsonLine(line);
        handlers.onLine(line, parsed);
        if (parsed?.event === "error") {
          sawErrorEvent = true;
          handlers.onError(formatBuildError(parsed) ?? "Build failed.");
        }
      });
    } catch (err) {
      handlers.onError(`Build stream failed: ${formatErrorMessage(err)}`);
      return;
    }
  }

  if (!res.ok && !sawErrorEvent) {
    const statusText = res.statusText ? ` ${res.statusText}` : "";
    handlers.onError(`Build request failed (HTTP ${res.status}${statusText}).`);
  }
}
