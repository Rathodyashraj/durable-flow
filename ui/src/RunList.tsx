import { useState } from "react";
import { api, type ExecutionInfo, type Status } from "./api";
import { ago, statusLabel, statusTone } from "./format";
import { usePoll } from "./usePoll";

const FILTERS: { label: string; status?: Status }[] = [
  { label: "All" },
  { label: "Running", status: "WORKFLOW_EXECUTION_STATUS_RUNNING" },
  { label: "Completed", status: "WORKFLOW_EXECUTION_STATUS_COMPLETED" },
  { label: "Failed", status: "WORKFLOW_EXECUTION_STATUS_FAILED" },
  { label: "Canceled", status: "WORKFLOW_EXECUTION_STATUS_CANCELED" },
  { label: "Terminated", status: "WORKFLOW_EXECUTION_STATUS_TERMINATED" },
];

export function RunList() {
  const [status, setStatus] = useState<Status>();
  const [prefix, setPrefix] = useState("");
  const [extra, setExtra] = useState<ExecutionInfo[]>([]);
  const [more, setMore] = useState<string>();
  const { data, error } = usePoll(async () => {
    const res = await api.list({ status, workflowIdPrefix: prefix || undefined, pageSize: 50 });
    setMore(res.nextPageToken);
    setExtra([]);
    return res.executions ?? [];
  }, [status, prefix]);

  const loadMore = async () => {
    const res = await api.list({ status, workflowIdPrefix: prefix || undefined, pageSize: 50, nextPageToken: more });
    setExtra((x) => [...x, ...(res.executions ?? [])]);
    setMore(res.nextPageToken);
  };
  const rows = [...(data ?? []), ...extra];

  return (
    <section className="list">
      <div className="list-head">
        <h1>Runs</h1>
        <div className="filters" role="group" aria-label="Filter by status">
          {FILTERS.map((f) => (
            <button key={f.label} className={f.status === status ? "chip on" : "chip"} onClick={() => setStatus(f.status)} aria-pressed={f.status === status}>
              {f.label}
            </button>
          ))}
        </div>
        <input className="search" placeholder="Workflow ID starts with…" value={prefix} onChange={(e) => setPrefix(e.target.value)} aria-label="Workflow ID prefix" />
      </div>

      {error && <p className="notice bad">Cannot reach the server: {error.message}. Is dfserver running on this address?</p>}
      {data && rows.length === 0 && (
        <div className="empty">
          <p>No runs {status ? `with status ${statusLabel[status].toLowerCase()}` : "yet"}.</p>
          <p className="hint">Start one with <code>go run ./examples/payment_saga/starter --id order-1</code></p>
        </div>
      )}
      {rows.length > 0 && (
        <table className="runs">
          <thead>
            <tr>
              <th>Workflow ID</th>
              <th>Type</th>
              <th>Status</th>
              <th className="num">Events</th>
              <th>Started</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.execution.runId}>
                <td>
                  <a href={`#/runs/${encodeURIComponent(r.execution.workflowId)}`}>{r.execution.workflowId}</a>
                </td>
                <td>{r.workflowType}</td>
                <td>
                  <span className={`status ${statusTone(r.status)}`}>{statusLabel[r.status]}</span>
                </td>
                <td className="num">{r.historyLength}</td>
                <td title={r.startTime}>{ago(r.startTime)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {more && (
        <button className="btn quiet" onClick={loadMore}>
          Show older runs
        </button>
      )}
    </section>
  );
}
