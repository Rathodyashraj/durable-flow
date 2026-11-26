import { useMemo, useState } from "react";
import { api, type PendingActivity } from "./api";
import { ago, failureText, fmtClock, fmtDuration, fmtTime, parseDuration, statusLabel, statusTone } from "./format";
import { buildRows, type Row } from "./timeline";
import { usePoll } from "./usePoll";

export function RunDetail({ workflowId }: { workflowId: string }) {
  const { data, error, refresh } = usePoll(async () => {
    const d = await api.describe(workflowId);
    const events = await api.history(workflowId, d.info.execution.runId);
    return { ...d, events };
  }, [workflowId]);
  const [showPlumbing, setShowPlumbing] = useState(false);
  const rows = useMemo(() => (data ? buildRows(data.events) : []), [data]);

  if (error && !data) return <p className="notice bad">Could not load {workflowId}: {error.message}</p>;
  if (!data) return <p className="loading">Loading {workflowId}…</p>;

  const { info } = data;
  const running = info.status === "WORKFLOW_EXECUTION_STATUS_RUNNING";
  const visible = rows.filter((r) => showPlumbing || !r.bookkeeping);
  const duration = (info.closeTime ? new Date(info.closeTime) : new Date()).getTime() - new Date(info.startTime).getTime();

  return (
    <div className="detail">
      <section className="ledger-col">
        <div className="run-title">
          <h1>{info.execution.workflowId}</h1>
          <span className={`status big ${statusTone(info.status)}`}>{statusLabel[info.status]}</span>
        </div>
        <p className="run-sub">
          {info.workflowType} on {info.taskQueue}, started {fmtTime(info.startTime)}, {running ? "running for" : "took"} {fmtDuration(duration)}
        </p>

        <div className="ledger-head">
          <h2>History</h2>
          <label className="toggle">
            <input type="checkbox" checked={showPlumbing} onChange={(e) => setShowPlumbing(e.target.checked)} />
            Show workflow tasks ({rows.filter((r) => r.bookkeeping).length})
          </label>
        </div>
        <ol className="ledger" aria-label="Event history">
          {visible.map((r) => (
            <LedgerRow key={r.id} row={r} />
          ))}
        </ol>
      </section>

      <aside className="side">
        <Facts info={data.info} />
        {running && <Actions workflowId={workflowId} onDone={refresh} />}
        <Pending acts={data.pendingActivities ?? []} running={running} />
      </aside>
    </div>
  );
}

function LedgerRow({ row }: { row: Row }) {
  const [open, setOpen] = useState(false);
  const hasData = Array.isArray(row.data) ? row.data.length > 0 : row.data !== undefined;
  return (
    <li className={`ev t-${row.tone}${row.bookkeeping ? " plumbing" : ""}`} id={`ev-${row.id}`}>
      <span className="ev-id">{row.id}</span>
      <span className="ev-dot" aria-hidden="true" />
      <div className="ev-body">
        <div className="ev-line">
          <span className="ev-title">{row.title}</span>
          {row.ref !== undefined && (
            <a className="ev-ref" href={`#ev-${row.ref}`} onClick={(e) => { e.preventDefault(); document.getElementById(`ev-${row.ref}`)?.scrollIntoView({ behavior: "smooth", block: "center" }); }}>
              answers {row.ref}
            </a>
          )}
          {row.flag && <span className="ev-flag">{row.flag}</span>}
          <time className="ev-time" dateTime={row.time}>{fmtClock(row.time)}</time>
        </div>
        {row.detail && <p className="ev-detail">{row.detail}</p>}
        {hasData && (
          <>
            <button className="ev-more" onClick={() => setOpen((o) => !o)} aria-expanded={open}>
              {open ? "Hide data" : "Show data"}
            </button>
            {open && <pre className="ev-data">{JSON.stringify(row.data, null, 2)}</pre>}
          </>
        )}
      </div>
    </li>
  );
}

function Facts({ info }: { info: { execution: { workflowId: string; runId: string }; historyLength: string; closeTime?: string } }) {
  return (
    <dl className="facts">
      <dt>Run ID</dt>
      <dd className="mono">{info.execution.runId}</dd>
      <dt>Events</dt>
      <dd>{info.historyLength}</dd>
      {info.closeTime && (
        <>
          <dt>Closed</dt>
          <dd>{fmtTime(info.closeTime)}</dd>
        </>
      )}
    </dl>
  );
}

function Pending({ acts, running }: { acts: PendingActivity[]; running: boolean }) {
  if (!running) return null;
  return (
    <section className="panel">
      <h2>Waiting on</h2>
      {acts.length === 0 ? (
        <p className="hint">No activities in flight. The workflow is waiting for a timer, a signal or its next workflow task.</p>
      ) : (
        <ul className="pending">
          {acts.map((a) => (
            <li key={a.scheduledEventId}>
              <div className="p-head">
                <strong>{a.activityType}</strong>
                <span className={`state ${a.state === "STARTED" ? "run" : "wait"}`}>
                  {a.state === "STARTED" ? "running" : a.state === "SCHEDULED" ? (a.attempt > 1 ? "waiting to retry" : "waiting for a worker") : "cancelling"}
                </span>
              </div>
              <p>
                Attempt {a.attempt}
                {a.lastWorkerIdentity && a.state === "STARTED" ? ` on ${a.lastWorkerIdentity}` : ""}
                {a.startedTime && a.state === "STARTED" ? `, started ${ago(a.startedTime)}` : ""}
              </p>
              {a.state === "STARTED" && a.heartbeatTimeout && (
                <p className={heartbeatLate(a) ? "warn" : ""}>
                  {a.lastHeartbeatTime ? `Last heartbeat ${ago(a.lastHeartbeatTime)}` : "No heartbeat yet"}; presumed dead after {fmtDuration(parseDuration(a.heartbeatTimeout))} of silence
                </p>
              )}
              {a.lastFailure && <p className="warn">Previous attempt: {failureText(a.lastFailure)}</p>}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function heartbeatLate(a: PendingActivity): boolean {
  const last = a.lastHeartbeatTime ?? a.startedTime;
  return !!last && Date.now() - new Date(last).getTime() > parseDuration(a.heartbeatTimeout);
}

function Actions({ workflowId, onDone }: { workflowId: string; onDone: () => void }) {
  const [mode, setMode] = useState<"signal" | "terminate" | null>(null);
  const [name, setName] = useState("");
  const [input, setInput] = useState("");
  const [reason, setReason] = useState("");
  const [msg, setMsg] = useState<{ tone: string; text: string }>();

  const run = async (what: string, fn: () => Promise<unknown>) => {
    try {
      await fn();
      setMsg({ tone: "ok", text: what });
      setMode(null);
      onDone();
    } catch (e) {
      setMsg({ tone: "bad", text: (e as Error).message });
    }
  };
  const sendSignal = () => {
    let value: unknown;
    if (input.trim()) {
      try {
        value = JSON.parse(input);
      } catch {
        setMsg({ tone: "bad", text: "Signal input must be valid JSON, for example {\"approved\": true}" });
        return;
      }
    }
    void run(`Signal ${name} sent`, () => api.signal(workflowId, name, value));
  };

  return (
    <section className="panel">
      <h2>Act on this run</h2>
      <div className="actions">
        <button className="btn" onClick={() => setMode(mode === "signal" ? null : "signal")} aria-expanded={mode === "signal"}>Send signal</button>
        <button className="btn" onClick={() => void run("Cancellation requested", () => api.cancel(workflowId))}>Request cancellation</button>
        <button className="btn danger" onClick={() => setMode(mode === "terminate" ? null : "terminate")} aria-expanded={mode === "terminate"}>Terminate</button>
      </div>
      {mode === "signal" && (
        <form className="form" onSubmit={(e) => { e.preventDefault(); sendSignal(); }}>
          <label>Signal name<input value={name} onChange={(e) => setName(e.target.value)} placeholder="manager_approval" required /></label>
          <label>Input (JSON, optional)<textarea value={input} onChange={(e) => setInput(e.target.value)} rows={3} placeholder='{"approved": true, "by": "grace"}' /></label>
          <button className="btn primary" type="submit">Send signal</button>
        </form>
      )}
      {mode === "terminate" && (
        <form className="form" onSubmit={(e) => { e.preventDefault(); void run("Workflow terminated", () => api.terminate(workflowId, reason)); }}>
          <p className="hint">Terminating stops the run at once. No workflow code runs, so compensations do not happen. Request cancellation instead to let the workflow clean up.</p>
          <label>Reason<input value={reason} onChange={(e) => setReason(e.target.value)} placeholder="stuck after bad deploy" required /></label>
          <button className="btn danger" type="submit">Terminate</button>
        </form>
      )}
      {msg && <p className={`notice ${msg.tone}`} role="status">{msg.text}</p>}
    </section>
  );
}
