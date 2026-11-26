package telemetry

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Prometheus names follow from these (dots → underscores, unit and _total
// suffixes): df.task.dispatch.latency [s] → df_task_dispatch_latency_seconds.

// Instrumentation scope for the server.
const scope = "github.com/Rathodyashraj/durable-flow"

// Latency buckets in seconds, 1 ms .. 5 min.
var latencyBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}

// Server metrics. Labels are low-cardinality: queue, kind, outcome, op.
var (
	// DispatchLatency: from a task becoming visible to a worker receiving it.
	DispatchLatency = histogram("df.task.dispatch.latency", "Time from a task becoming visible to its claim by a poller")
	// PollWait: how long a poll waited (result=task|empty).
	PollWait = histogram("df.poll.wait", "Time a worker poll waited before returning")
	// TimerLateness: database now() at firing minus the timer's fire_at.
	TimerLateness = histogram("df.timer.lateness", "How late timers fire relative to their deadline")
	// UpdateDuration: one history update transaction (op = what changed).
	UpdateDuration = histogram("df.history.update.duration", "Duration of history update transactions")

	// WorkflowTasks by outcome: completed | failed | timed_out.
	WorkflowTasks = counter("df.workflow.tasks", "Workflow tasks finished, by outcome")
	// ActivityAttempts by outcome: completed | failed | canceled | timed_out.
	ActivityAttempts = counter("df.activity.attempts", "Activity attempts finished, by outcome")
	// Transitions counts committed state transitions (history updates).
	Transitions = counter("df.history.transitions", "Committed state transitions")
)

// Meter is the server's meter (for observable instruments).
func Meter() metric.Meter { return otel.Meter(scope) }

func histogram(name, desc string) metric.Float64Histogram {
	h, err := Meter().Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(latencyBuckets...))
	if err != nil {
		panic(err)
	}
	return h
}

func counter(name, desc string) metric.Int64Counter {
	c, err := Meter().Int64Counter(name, metric.WithDescription(desc))
	if err != nil {
		panic(err)
	}
	return c
}

// Tracer is the server's tracer.
func Tracer() trace.Tracer { return otel.Tracer(scope) }
