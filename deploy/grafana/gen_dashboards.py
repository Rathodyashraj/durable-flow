#!/usr/bin/env python3
"""Generates the Grafana dashboards in deploy/grafana/dashboards/.

    python3 deploy/grafana/gen_dashboards.py

The JSON files are committed (Grafana provisions them from disk); edit this
script rather than the JSON so the five dashboards stay consistent.
"""
import json
import os

DS = {"type": "prometheus", "uid": "prometheus"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboards")


def q(expr, legend):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": legend[:20] or "A"}


def p99(metric, by="", q_=0.99):
    by_ = f", {by}" if by else ""
    return f"histogram_quantile({q_}, sum by (le{by_}) (rate({metric}_bucket[1m])))"


def panel(title, targets, unit="short", kind="timeseries", desc=""):
    return {"title": title, "type": kind, "description": desc, "datasource": DS, "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}}}


def dashboard(uid, title, panels, desc):
    out = []
    for i, p in enumerate(panels):
        p = dict(p, id=i + 1, gridPos={"h": 8, "w": 12, "x": (i % 2) * 12, "y": (i // 2) * 8})
        out.append(p)
    return {"uid": uid, "title": title, "description": desc, "tags": ["durableflow"], "timezone": "browser",
            "refresh": "5s", "time": {"from": "now-30m", "to": "now"}, "schemaVersion": 39, "panels": out}


latency_q = lambda m, by, legend: [q(p99(m, by, 0.5), f"p50 {legend}"), q(p99(m, by, 0.95), f"p95 {legend}"),
                                   q(p99(m, by, 0.99), f"p99 {legend}")]

DASHBOARDS = {
    "server": dashboard("df-server", "DurableFlow · Server", [
        panel("RPCs/s by method", [q('sum by (rpc_method) (rate(rpc_server_call_duration_seconds_count[1m]))', "{{rpc_method}}")], "reqps"),
        panel("RPC p99 by method", [q(p99("rpc_server_call_duration_seconds", "rpc_method"), "{{rpc_method}}")], "s"),
        panel("RPC errors/s by code", [q('sum by (rpc_response_status_code) (rate(rpc_server_call_duration_seconds_count{rpc_response_status_code!="OK"}[1m]))', "{{rpc_response_status_code}}")], "reqps"),
        panel("State transitions/s by op", [q('sum by (op) (rate(df_history_transitions_total[1m]))', "{{op}}")], "ops",
              desc="Committed history transactions: the engine's real throughput."),
        panel("Update transaction p99 by op", [q(p99("df_history_update_duration_seconds", "op"), "{{op}}")], "s"),
        panel("Workflow tasks/s by outcome", [q('sum by (outcome) (rate(df_workflow_tasks_total[1m]))', "{{outcome}}")], "ops"),
        panel("Activity attempts/s by outcome", [q('sum by (outcome) (rate(df_activity_attempts_total[1m]))', "{{outcome}}")], "ops"),
        panel("Worker replay time (p50/p99)", latency_q("df_replay_duration_seconds", "", "replay"), "s",
              desc="Time for an SDK worker to replay a history and produce commands."),
    ], "RPCs, transitions, workflow-task and activity outcomes."),
    "matching": dashboard("df-matching", "DurableFlow · Matching", [
        panel("Dispatch latency (visible → claimed)", latency_q("df_task_dispatch_latency_seconds", "", ""), "s"),
        panel("Dispatch p99 by queue/kind", [q(p99("df_task_dispatch_latency_seconds", "queue, kind"), "{{queue}} {{kind}}")], "s"),
        panel("Ready-task backlog", [q('sum by (queue, kind) (df_tasks_ready)', "{{queue}} {{kind}}")], "short",
              desc="Tasks visible and waiting for a poller. Growing = workers cannot keep up."),
        panel("Tasks dispatched/s", [q('sum by (queue, kind) (rate(df_task_dispatch_latency_seconds_count[1m]))', "{{queue}} {{kind}}")], "ops"),
        panel("Poll wait p50 by result", [q(p99("df_poll_wait_seconds", "result", 0.5), "{{result}}")], "s"),
        panel("Polls/s by result", [q('sum by (result) (rate(df_poll_wait_seconds_count[1m]))', "{{result}}")], "reqps"),
    ], "Task queues: dispatch latency, backlog, long polls."),
    "timers": dashboard("df-timers", "DurableFlow · Timers", [
        panel("Timer lateness (fired − fire_at)", latency_q("df_timer_lateness_seconds", "", ""), "s"),
        panel("Lateness p99 by kind", [q(p99("df_timer_lateness_seconds", "kind"), "{{kind}}")], "s"),
        panel("Timers fired/s by kind", [q('sum by (kind) (rate(df_timer_lateness_seconds_count[1m]))', "{{kind}}")], "ops"),
        panel("Timeouts that ended an attempt/s", [
            q('sum(rate(df_workflow_tasks_total{outcome="timed_out"}[1m]))', "workflow task"),
            q('sum(rate(df_activity_attempts_total{outcome="timed_out"}[1m]))', "activity")], "ops"),
    ], "Durable timers and timeouts."),
    "postgres": dashboard("df-postgres", "DurableFlow · Postgres", [
        panel("Commits and rollbacks/s", [
            q('sum(rate(pg_stat_database_xact_commit{datname="durableflow"}[1m]))', "commits"),
            q('sum(rate(pg_stat_database_xact_rollback{datname="durableflow"}[1m]))', "rollbacks")], "ops"),
        panel("Connections by state", [q('sum by (state) (pg_stat_activity_count{datname="durableflow"})', "{{state}}")]),
        panel("Dead tuples in hot tables", [q('pg_stat_user_tables_n_dead_tup{relname=~"tasks|timer_tasks|workflow_executions|activity_infos"}', "{{relname}}")],
              desc="tasks and timer_tasks are insert/delete queues: autovacuum must keep up."),
        panel("Deadlocks and conflicts/s", [
            q('sum(rate(pg_stat_database_deadlocks{datname="durableflow"}[1m]))', "deadlocks"),
            q('sum(rate(pg_stat_database_conflicts{datname="durableflow"}[1m]))', "conflicts")], "ops"),
        panel("Database size", [q('pg_database_size_bytes{datname="durableflow"}', "durableflow")], "bytes"),
        panel("Rows inserted/deleted/s", [
            q('sum(rate(pg_stat_database_tup_inserted{datname="durableflow"}[1m]))', "inserted"),
            q('sum(rate(pg_stat_database_tup_deleted{datname="durableflow"}[1m]))', "deleted")], "ops"),
    ], "The only store: transactions, connections, vacuum health."),
    "chaos": dashboard("df-chaos", "DurableFlow · Chaos run", [
        panel("Workflow tasks/s by outcome", [
            q('sum by (outcome) (rate(df_workflow_tasks_total[1m]))', "wft {{outcome}}")], "ops"),
        panel("Activity attempts failing or timing out/s", [
            q('sum by (outcome) (rate(df_activity_attempts_total{outcome!="completed"}[1m]))', "{{outcome}}")], "ops"),
        panel("Process restarts (5m)", [q('changes(process_start_time_seconds[5m])', "{{job}} {{instance}}")],
              desc="dfserver and worker restarts: kills and failpoint crashes."),
        panel("Ready-task backlog", [q('sum by (queue, kind) (df_tasks_ready)', "{{queue}} {{kind}}")]),
        panel("Timer lateness p99", [q(p99("df_timer_lateness_seconds"), "p99")], "s"),
        panel("Scrape health (up)", [q('up', "{{job}} {{instance}}")], desc="0 = target down (killed or paused)."),
    ], "What the system looks like while test/chaos is breaking it."),
}

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for name, d in DASHBOARDS.items():
        with open(os.path.join(OUT, f"{name}.json"), "w") as f:
            json.dump(d, f, indent=2)
            f.write("\n")
    print(f"wrote {len(DASHBOARDS)} dashboards to {OUT}")
