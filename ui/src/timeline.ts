import { decodePayloads, type Failure, type HistoryEvent, type Payloads } from "./api";
import { attrs, eventKind, failureText, fmtDuration, parseDuration } from "./format";

export type Tone = "ok" | "bad" | "wait" | "run" | "quiet";

// One row of the ledger: an event, described for people.
export interface Row {
  id: number;
  time: string;
  kind: string;
  tone: Tone;
  title: string; // what happened, in words
  detail?: string; // the one fact worth reading
  data?: unknown; // decoded input/result, shown on demand
  ref?: number; // the event this one answers (e.g. the activity it completes)
  bookkeeping: boolean; // workflow-task plumbing, hidden by default
  flag?: string; // margin flag: "retried", "timed out", "late"...
}

type Sched = { activityType?: string; activityId?: string; input?: Payloads };

export function buildRows(events: HistoryEvent[]): Row[] {
  const byId = new Map<number, HistoryEvent>(events.map((e) => [Number(e.eventId), e]));
  const started = new Map<number, { attempt?: number; identity?: string; lastFailure?: Failure }>();
  const timerStarts = new Map<string, HistoryEvent>();
  for (const ev of events) {
    const k = eventKind(ev);
    if (k === "activityTaskStarted") {
      const a = attrs<{ scheduledEventId: string; attempt?: number; identity?: string; lastFailure?: Failure }>(ev);
      started.set(Number(a.scheduledEventId), a);
    }
  }

  return events.map((ev): Row => {
    const id = Number(ev.eventId);
    const kind = eventKind(ev);
    const base = { id, time: ev.eventTime, kind, bookkeeping: false, tone: "quiet" as Tone };
    const since = (refId: number) => {
      const r = byId.get(refId);
      return r ? new Date(ev.eventTime).getTime() - new Date(r.eventTime).getTime() : 0;
    };
    const activityName = (schedId: number) => attrs<Sched>(byId.get(schedId)!).activityType ?? `activity #${schedId}`;

    switch (kind) {
      case "workflowExecutionStarted": {
        const a = attrs<{ workflowType: string; taskQueue: string; input?: Payloads; identity?: string }>(ev);
        return { ...base, tone: "run", title: `${a.workflowType} started`, detail: `on queue ${a.taskQueue}`, data: decodePayloads(a.input) };
      }
      case "workflowTaskScheduled":
      case "workflowTaskStarted":
      case "workflowTaskCompleted":
        return { ...base, bookkeeping: true, title: kind === "workflowTaskCompleted" ? "Workflow code ran" : kind === "workflowTaskStarted" ? "Worker picked up workflow task" : "Workflow task scheduled", detail: kind === "workflowTaskStarted" ? (attrs<{ identity?: string }>(ev).identity ?? "") : undefined };
      case "workflowTaskTimedOut":
        return { ...base, tone: "wait", title: "Workflow task timed out", detail: "the worker did not answer in time; it was rescheduled", flag: "timed out" };
      case "workflowTaskFailed": {
        const a = attrs<{ cause?: string; failure?: Failure }>(ev);
        return { ...base, tone: "bad", title: "Workflow task failed", detail: `${a.cause ?? ""} ${failureText(a.failure)}`.trim(), flag: "failed" };
      }
      case "activityTaskScheduled": {
        const a = attrs<Sched>(ev);
        return { ...base, tone: "run", title: `${a.activityType} scheduled`, data: decodePayloads(a.input) };
      }
      case "activityTaskStarted": {
        const a = attrs<{ scheduledEventId: string; attempt?: number; identity?: string; lastFailure?: Failure }>(ev);
        const n = a.attempt ?? 1;
        return {
          ...base, ref: Number(a.scheduledEventId), tone: n > 1 ? "wait" : "quiet",
          title: `${activityName(Number(a.scheduledEventId))} started, attempt ${n}`,
          detail: `${a.identity ? `On ${a.identity}` : ""}${n > 1 && a.lastFailure ? `${a.identity ? "; the" : "The"} previous attempt failed: ${failureText(a.lastFailure)}` : ""}`,
          flag: n > 1 ? `attempt ${n}` : undefined,
        };
      }
      case "activityTaskCompleted": {
        const a = attrs<{ scheduledEventId: string; result?: Payloads }>(ev);
        const s = Number(a.scheduledEventId);
        const n = started.get(s)?.attempt ?? 1;
        return { ...base, ref: s, tone: "ok", title: `${activityName(s)} completed`, detail: `${fmtDuration(since(s))} after scheduling${n > 1 ? `, on attempt ${n}` : ""}`, data: decodePayloads(a.result) };
      }
      case "activityTaskFailed": {
        const a = attrs<{ scheduledEventId: string; failure?: Failure }>(ev);
        const s = Number(a.scheduledEventId);
        return { ...base, ref: s, tone: "bad", title: `${activityName(s)} failed`, detail: failureText(a.failure), flag: "failed" };
      }
      case "activityTaskTimedOut": {
        const a = attrs<{ scheduledEventId: string; timeoutType?: string; lastFailure?: Failure }>(ev);
        const s = Number(a.scheduledEventId);
        const t = (a.timeoutType ?? "").replace("TIMEOUT_TYPE_", "").toLowerCase().replace(/_/g, "-");
        return { ...base, ref: s, tone: "bad", title: `${activityName(s)} timed out`, detail: `${t} timeout${a.lastFailure ? `; last failure: ${failureText(a.lastFailure)}` : ""}`, flag: "timed out" };
      }
      case "activityTaskCancelRequested":
        return { ...base, tone: "wait", ref: Number(attrs<{ scheduledEventId: string }>(ev).scheduledEventId), title: "Activity cancellation requested" };
      case "activityTaskCanceled": {
        const s = Number(attrs<{ scheduledEventId: string }>(ev).scheduledEventId);
        return { ...base, ref: s, tone: "wait", title: `${activityName(s)} canceled` };
      }
      case "timerStarted": {
        const a = attrs<{ timerId: string; startToFireTimeout?: string }>(ev);
        timerStarts.set(a.timerId, ev);
        return { ...base, tone: "run", title: `Durable timer started`, detail: `due in ${fmtDuration(parseDuration(a.startToFireTimeout))}` };
      }
      case "timerFired": {
        const a = attrs<{ timerId: string; startedEventId?: string }>(ev);
        const st = timerStarts.get(a.timerId);
        let detail = "", flag: string | undefined;
        if (st) {
          const due = new Date(st.eventTime).getTime() + parseDuration(attrs<{ startToFireTimeout?: string }>(st).startToFireTimeout);
          const late = new Date(ev.eventTime).getTime() - due;
          detail = late > 1000 ? `${fmtDuration(late)} after its deadline` : "on time";
          if (late > 1000) flag = "late";
        }
        return { ...base, ref: st ? Number(st.eventId) : undefined, tone: flag ? "wait" : "ok", title: "Timer fired", detail, flag };
      }
      case "timerCanceled":
        return { ...base, tone: "quiet", title: "Timer canceled" };
      case "workflowExecutionSignaled": {
        const a = attrs<{ signalName: string; input?: Payloads; identity?: string }>(ev);
        return { ...base, tone: "run", title: `Signal ${a.signalName} received`, detail: a.identity ? `from ${a.identity}` : undefined, data: decodePayloads(a.input) };
      }
      case "workflowExecutionCancelRequested":
        return { ...base, tone: "wait", title: "Cancellation requested", detail: attrs<{ identity?: string }>(ev).identity };
      case "markerRecorded": {
        const name = attrs<{ markerName: string }>(ev).markerName;
        return { ...base, title: name.startsWith("Version/") ? `Code version recorded for ${name.slice(8)}` : `Marker ${name}` };
      }
      case "workflowExecutionCompleted":
        return { ...base, tone: "ok", title: "Workflow completed", data: decodePayloads(attrs<{ result?: Payloads }>(ev).result) };
      case "workflowExecutionFailed":
        return { ...base, tone: "bad", title: "Workflow failed", detail: failureText(attrs<{ failure?: Failure }>(ev).failure) };
      case "workflowExecutionCanceled":
        return { ...base, tone: "wait", title: "Workflow canceled" };
      case "workflowExecutionTerminated":
        return { ...base, tone: "bad", title: "Workflow terminated", detail: attrs<{ reason?: string }>(ev).reason };
      case "workflowExecutionTimedOut":
        return { ...base, tone: "bad", title: "Workflow timed out" };
      default:
        return { ...base, title: kind };
    }
  });
}
