package worker

import (
	"context"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// The SDK uses the global OpenTelemetry providers: no-ops until the
// application installs real ones.
const scope = "github.com/Rathodyashraj/durable-flow/sdk"

func tracer() trace.Tracer { return otel.Tracer(scope) }

// runTrace returns a context carrying the run's trace from a task header
// (W3C traceparent), or a plain context if the run is untraced.
func runTrace(header map[string]string) context.Context {
	return propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier(header))
}

var replayHist = sync.OnceValue(func() metric.Float64Histogram {
	h, _ := otel.Meter(scope).Float64Histogram("df.replay.duration",
		metric.WithDescription("Time to replay history and produce a workflow task's commands"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
	return h
})

func replayDuration() metric.Float64Histogram { return replayHist() }

var stickyCounter = sync.OnceValue(func() metric.Int64Counter {
	c, _ := otel.Meter(scope).Int64Counter("df.sticky.lookups",
		metric.WithDescription("Workflow tasks served from the sticky cache (hit) or replayed in full (miss)"))
	return c
})

func stickyLookups() metric.Int64Counter { return stickyCounter() }
