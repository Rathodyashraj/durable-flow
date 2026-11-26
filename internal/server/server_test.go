package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoadConfigDefaultsAndOverrides(t *testing.T) {
	c, err := LoadConfig(env(map[string]string{"DF_DB_URL": "postgres://x"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.RPCAddr != ":7233" || c.DBPoolSize != 32 || c.WFTTimeout != 10*time.Second ||
		c.MaxPayloadBytes != 262144 || c.Shards != 1 || !c.Migrate || c.LogLevel != slog.LevelInfo {
		t.Fatalf("unexpected defaults: %+v", c)
	}

	c, err = LoadConfig(env(map[string]string{
		"DF_DB_URL": "postgres://x", "DF_RPC_ADDR": ":9999", "DF_DB_POOL_SIZE": "8",
		"DF_WFT_TIMEOUT": "3s", "DF_SHARDS": "16", "DF_MIGRATE": "false", "DF_LOG_LEVEL": "debug",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.RPCAddr != ":9999" || c.DBPoolSize != 8 || c.WFTTimeout != 3*time.Second ||
		c.Shards != 16 || c.Migrate || c.LogLevel != slog.LevelDebug {
		t.Fatalf("overrides not applied: %+v", c)
	}
}

func TestLoadConfigReportsEveryError(t *testing.T) {
	_, err := LoadConfig(env(map[string]string{
		"DF_DB_POOL_SIZE": "0", "DF_WFT_TIMEOUT": "soon", "DF_MIGRATE": "maybe",
	}))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"DF_DB_URL", "DF_DB_POOL_SIZE", "DF_WFT_TIMEOUT", "DF_MIGRATE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
}

// Boot the real server on a random port; talk gRPC over h2c and JSON over
// HTTP/1.1; then shut it down gracefully.
func TestServerServesGRPCAndJSONAndShutsDown(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{"DF_DB_URL": pgtest.DSN(t), "DF_RPC_ADDR": "127.0.0.1:0"}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() { done <- Run(ctx, cfg, log, ready) }()

	var addr string
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("server did not become ready")
	}
	base := "http://" + addr

	// gRPC needs HTTP/2; without TLS that is h2c.
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	h2c := &http.Client{Transport: &http.Transport{Protocols: p}}
	grpc := dfv1connect.NewWorkflowServiceClient(h2c, base, connect.WithGRPC())
	res, err := grpc.StartWorkflowExecution(ctx, connect.NewRequest(&dfv1.StartWorkflowExecutionRequest{
		WorkflowId: "order-1", WorkflowType: "PaymentWorkflow", TaskQueue: "payments", RequestId: "r1",
	}))
	if err != nil {
		t.Fatalf("gRPC start: %v", err)
	}
	if !res.Msg.Started {
		t.Fatal("not started")
	}

	// Plain HTTP/1.1 + JSON, as curl or the UI would call it.
	body := strings.NewReader(`{"execution":{"workflowId":"order-1"}}`)
	resp, err := http.Post(base+"/durableflow.v1.WorkflowService/GetWorkflowExecutionHistory", "application/json", body)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "workflowExecutionStarted") ||
		!strings.Contains(string(raw), "workflowTaskScheduled") {
		t.Fatalf("JSON history: %d %s", resp.StatusCode, raw)
	}

	for _, path := range []string{"/healthz", "/readyz"} {
		r, err := http.Get(base + path)
		if err != nil || r.StatusCode != http.StatusOK {
			t.Fatalf("%s: %v %v", path, r, err)
		}
		_ = r.Body.Close()
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not shut down")
	}
}
