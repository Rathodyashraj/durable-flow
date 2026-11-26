// A tiny Connect-protocol client: POST JSON to /<service>/<method>. The
// server speaks protojson (camelCase fields, int64 as strings, enums as names).

const SERVICE = "/durableflow.v1.WorkflowService/";

export class ApiError extends Error {
  constructor(public code: string, message: string) {
    super(message);
  }
}

async function call<T>(method: string, body: object): Promise<T> {
  const res = await fetch(SERVICE + method, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await res.text();
  const data = text ? JSON.parse(text) : {};
  if (!res.ok) throw new ApiError(data.code ?? String(res.status), data.message ?? res.statusText);
  return data as T;
}

export type Status =
  | "WORKFLOW_EXECUTION_STATUS_RUNNING"
  | "WORKFLOW_EXECUTION_STATUS_COMPLETED"
  | "WORKFLOW_EXECUTION_STATUS_FAILED"
  | "WORKFLOW_EXECUTION_STATUS_CANCELED"
  | "WORKFLOW_EXECUTION_STATUS_TERMINATED"
  | "WORKFLOW_EXECUTION_STATUS_TIMED_OUT";

export interface ExecutionInfo {
  execution: { workflowId: string; runId: string };
  workflowType: string;
  taskQueue: string;
  status: Status;
  startTime: string;
  closeTime?: string;
  historyLength: string;
}

export interface Failure {
  message?: string;
  type?: string;
  nonRetryable?: boolean;
  cause?: Failure;
}

export interface PendingActivity {
  scheduledEventId: string;
  activityId: string;
  activityType: string;
  state: "SCHEDULED" | "STARTED" | "CANCEL_REQUESTED";
  attempt: number;
  scheduledTime?: string;
  startedTime?: string;
  lastHeartbeatTime?: string;
  lastWorkerIdentity?: string;
  lastFailure?: Failure;
  heartbeatTimeout?: string;
  startToCloseTimeout?: string;
}

export interface Payload {
  metadata?: Record<string, string>; // base64 values
  data?: string; // base64
}
export interface Payloads {
  payloads?: Payload[];
}

// One history event: eventId, eventTime and exactly one attributes field.
export type HistoryEvent = { eventId: string; eventTime: string } & Record<string, unknown>;

export const api = {
  list(req: { status?: Status; workflowIdPrefix?: string; pageSize?: number; nextPageToken?: string }) {
    return call<{ executions?: ExecutionInfo[]; nextPageToken?: string }>("ListWorkflowExecutions", req);
  },
  describe(workflowId: string) {
    return call<{ info: ExecutionInfo; pendingActivities?: PendingActivity[] }>("DescribeWorkflowExecution", {
      execution: { workflowId },
    });
  },
  async history(workflowId: string, runId: string): Promise<HistoryEvent[]> {
    const events: HistoryEvent[] = [];
    let token: string | undefined;
    do {
      const page = await call<{ events?: HistoryEvent[]; nextPageToken?: string }>(
        "GetWorkflowExecutionHistory",
        { execution: { workflowId, runId }, pageSize: 500, nextPageToken: token },
      );
      events.push(...(page.events ?? []));
      token = page.nextPageToken;
    } while (token);
    return events;
  },
  signal(workflowId: string, signalName: string, input: unknown) {
    return call("SignalWorkflowExecution", {
      execution: { workflowId },
      signalName,
      input: input === undefined ? undefined : toPayloads(input),
      identity: "durableflow-ui",
      requestId: crypto.randomUUID(),
    });
  },
  cancel(workflowId: string) {
    return call("RequestCancelWorkflowExecution", {
      execution: { workflowId },
      identity: "durableflow-ui",
      requestId: crypto.randomUUID(),
    });
  },
  terminate(workflowId: string, reason: string) {
    return call("TerminateWorkflowExecution", { execution: { workflowId }, reason, identity: "durableflow-ui" });
  },
};

const b64 = (s: string) => btoa(String.fromCharCode(...new TextEncoder().encode(s)));
const unb64 = (s: string) => new TextDecoder().decode(Uint8Array.from(atob(s), (c) => c.charCodeAt(0)));

function toPayloads(v: unknown): Payloads {
  return { payloads: [{ metadata: { encoding: b64("json/plain") }, data: b64(JSON.stringify(v)) }] };
}

// decodePayloads renders the JSON values of a Payloads for display.
export function decodePayloads(p?: Payloads): unknown[] {
  return (p?.payloads ?? []).map((x) => {
    const enc = x.metadata?.encoding ? unb64(x.metadata.encoding) : "";
    if (enc === "binary/null" || !x.data) return null;
    const text = unb64(x.data);
    try {
      return enc.startsWith("json") ? JSON.parse(text) : text;
    } catch {
      return text;
    }
  });
}
