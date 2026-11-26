import type { Failure, HistoryEvent, Status } from "./api";

export const statusLabel: Record<Status, string> = {
  WORKFLOW_EXECUTION_STATUS_RUNNING: "Running",
  WORKFLOW_EXECUTION_STATUS_COMPLETED: "Completed",
  WORKFLOW_EXECUTION_STATUS_FAILED: "Failed",
  WORKFLOW_EXECUTION_STATUS_CANCELED: "Canceled",
  WORKFLOW_EXECUTION_STATUS_TERMINATED: "Terminated",
  WORKFLOW_EXECUTION_STATUS_TIMED_OUT: "Timed out",
};

export const statusTone = (s: Status) =>
  ({
    WORKFLOW_EXECUTION_STATUS_RUNNING: "run",
    WORKFLOW_EXECUTION_STATUS_COMPLETED: "ok",
    WORKFLOW_EXECUTION_STATUS_FAILED: "bad",
    WORKFLOW_EXECUTION_STATUS_CANCELED: "wait",
    WORKFLOW_EXECUTION_STATUS_TERMINATED: "bad",
    WORKFLOW_EXECUTION_STATUS_TIMED_OUT: "bad",
  })[s] ?? "run";

// protojson Duration: "2s", "0.250s".
export const parseDuration = (d?: string) => (d ? parseFloat(d) * 1000 : 0);

export function fmtDuration(ms: number): string {
  if (ms < 1) return "<1 ms";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 2 : 1)} s`;
  const m = Math.floor(ms / 60_000);
  const s = Math.round((ms % 60_000) / 1000);
  return m < 60 ? `${m} min ${s} s` : `${Math.floor(m / 60)} h ${m % 60} min`;
}

export function fmtTime(iso?: string): string {
  if (!iso) return "";
  const d = new Date(iso);
  return d.toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

export function fmtClock(iso: string): string {
  const d = new Date(iso);
  const ms = String(d.getMilliseconds()).padStart(3, "0");
  return `${d.toLocaleTimeString(undefined, { hour12: false })}.${ms}`;
}

export function ago(iso?: string, now = Date.now()): string {
  if (!iso) return "";
  const ms = now - new Date(iso).getTime();
  return ms < 1500 ? "just now" : `${fmtDuration(ms)} ago`;
}

const timeoutWords: Record<string, string> = {
  TIMEOUT_TYPE_HEARTBEAT: "no heartbeat in time (the worker probably died)",
  TIMEOUT_TYPE_START_TO_CLOSE: "the attempt ran past its start-to-close timeout",
  TIMEOUT_TYPE_SCHEDULE_TO_CLOSE: "the activity ran past its schedule-to-close timeout",
};

export function failureText(f?: Failure): string {
  if (!f) return "";
  const t = f.message?.match(/TIMEOUT_TYPE_[A-Z_]+/)?.[0];
  if (t && timeoutWords[t]) return timeoutWords[t];
  const head = f.type ? `${f.type}: ${f.message ?? ""}` : (f.message ?? "");
  return f.cause ? `${head} (caused by ${failureText(f.cause)})` : head;
}

// The event's attribute field name, e.g. "activityTaskScheduled".
export function eventKind(ev: HistoryEvent): string {
  return Object.keys(ev).find((k) => k !== "eventId" && k !== "eventTime") ?? "unknown";
}

export const attrs = <T = Record<string, unknown>>(ev: HistoryEvent) => (ev[eventKind(ev)] ?? {}) as T;

// "activityTaskScheduled" → "Activity task scheduled"
export function kindLabel(kind: string): string {
  const words = kind.replace(/([A-Z])/g, " $1").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}
