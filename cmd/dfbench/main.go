// Command dfbench drives load and checks invariants.
//
//	dfbench load   --address http://localhost:7233 --rate 5 --duration 5m --prefix run1 --manifest run1.jsonl
//	dfbench verify --db-url postgres://... --fakepay http://localhost:8090 --prefix run1 --manifest run1.jsonl
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"github.com/Rathodyashraj/durable-flow/internal/bench"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := root().ExecuteContext(ctx)
	stop()
	if err != nil {
		os.Exit(1)
	}
}

func root() *cobra.Command {
	r := &cobra.Command{Use: "dfbench", Short: "Load generator and invariant checker for DurableFlow", SilenceUsage: true}
	r.AddCommand(loadCmd(), verifyCmd(), sweepCmd())
	return r
}

func loadCmd() *cobra.Command {
	var (
		address, prefix, manifest string
		cfg                       bench.LoadConfig
	)
	c := &cobra.Command{
		Use:   "load",
		Short: "Start payment and loan workflows open-loop at a fixed rate",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cl, err := client.Dial(client.Options{HostPort: address, Identity: "dfbench"})
			if err != nil {
				return err
			}
			if prefix == "" {
				prefix = "bench-" + time.Now().UTC().Format("20060102-150405")
			}
			if manifest == "" {
				manifest = prefix + ".jsonl"
			}
			f, err := os.Create(manifest)
			if err != nil {
				return err
			}
			defer func() { _ = f.Close() }()
			cfg.Client, cfg.Prefix, cfg.Manifest = cl, prefix, f
			cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
			fmt.Fprintf(cmd.ErrOrStderr(), "load: prefix=%s rate=%.1f/s for %v → %s\n", prefix, cfg.Rate, cfg.Duration, manifest)
			res, err := bench.Load(cmd.Context(), cfg)
			out, _ := json.MarshalIndent(res, "", "  ")
			fmt.Fprintln(cmd.OutOrStdout(), string(out))
			return err
		},
	}
	f := c.Flags()
	f.StringVar(&address, "address", "http://localhost:7233", "server address")
	f.StringVar(&prefix, "prefix", "", "workflow ID prefix (default bench-<time>)")
	f.StringVar(&manifest, "manifest", "", "file for acknowledged starts (default <prefix>.jsonl)")
	f.Float64Var(&cfg.Rate, "rate", 5, "workflow starts per second")
	f.DurationVar(&cfg.Duration, "duration", time.Minute, "how long to keep starting")
	f.Float64Var(&cfg.DeclineFraction, "decline-fraction", 0.1, "fraction of payments with a declined card")
	f.Float64Var(&cfg.LoanFraction, "loan-fraction", 0.2, "fraction of starts that are loan workflows")
	f.DurationVar(&cfg.PaymentWait, "payment-wait", 2*time.Second, "payment's durable timer")
	f.DurationVar(&cfg.LoanWait, "loan-wait", 8*time.Second, "loan approval timeout")
	return c
}

func verifyCmd() *cobra.Command {
	var (
		dbURL, fakepayURL, prefix, manifest, jsonOut string
		loadEnded                                    string
	)
	c := &cobra.Command{
		Use:   "verify",
		Short: "Check the six invariants for one load run (run it after a grace period)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var entries []bench.Entry
			if manifest != "" {
				f, err := os.Open(manifest)
				if err != nil {
					return err
				}
				entries, err = bench.ReadManifest(f)
				_ = f.Close()
				if err != nil {
					return err
				}
			}
			ended := time.Now()
			if loadEnded != "" {
				t, err := time.Parse(time.RFC3339, loadEnded)
				if err != nil {
					return fmt.Errorf("--load-ended: %w", err)
				}
				ended = t
			}
			conn, err := pgx.Connect(cmd.Context(), dbURL)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(context.Background()) }()
			rep, err := bench.Verify(cmd.Context(), bench.VerifyConfig{
				DB: conn, FakePayURL: fakepayURL, Prefix: prefix, Manifest: entries, LoadEnded: ended,
			})
			if err != nil {
				return err
			}
			rep.WriteTable(cmd.OutOrStdout())
			if jsonOut != "" {
				b, _ := json.MarshalIndent(rep, "", "  ")
				if err := os.WriteFile(jsonOut, b, 0o644); err != nil {
					return err
				}
			}
			if !rep.Pass {
				return errors.New("invariants violated")
			}
			return nil
		},
	}
	f := c.Flags()
	f.StringVar(&dbURL, "db-url", "postgres://df:df@localhost:5432/durableflow?sslmode=disable", "DurableFlow database")
	f.StringVar(&fakepayURL, "fakepay", "http://localhost:8090", "FakePay base URL")
	f.StringVar(&prefix, "prefix", "", "workflow ID prefix of the run (required)")
	f.StringVar(&manifest, "manifest", "", "manifest written by dfbench load")
	f.StringVar(&jsonOut, "json", "", "also write the report as JSON here")
	f.StringVar(&loadEnded, "load-ended", "", "RFC 3339 time load stopped (default now): runs started before must be closed")
	_ = c.MarkFlagRequired("prefix")
	return c
}

func sweepCmd() *cobra.Command {
	var (
		address, dbURL, out, rates string
		cfg                        bench.SweepConfig
	)
	c := &cobra.Command{
		Use:   "sweep",
		Short: "Open-loop load at increasing fixed rates; latency percentiles and throughput per rate as CSV",
		RunE: func(cmd *cobra.Command, _ []string) error {
			for _, f := range strings.Split(rates, ",") {
				v, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
				if err != nil || v <= 0 {
					return fmt.Errorf("--rates: bad value %q", f)
				}
				cfg.Rates = append(cfg.Rates, v)
			}
			cl, err := client.Dial(client.Options{HostPort: address, Identity: "dfbench-sweep"})
			if err != nil {
				return err
			}
			conn, err := pgx.Connect(cmd.Context(), dbURL)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(context.Background()) }()
			cfg.Client, cfg.DB = cl, conn
			if cfg.Prefix == "" {
				cfg.Prefix = "sweep-" + time.Now().UTC().Format("20060102-150405")
			}
			cfg.Log = func(format string, args ...any) {
				fmt.Fprintf(cmd.ErrOrStderr(), time.Now().Format("15:04:05 ")+format+"\n", args...)
			}
			steps, err := bench.Sweep(cmd.Context(), cfg)
			w := cmd.OutOrStdout()
			if out != "" {
				f, ferr := os.Create(out)
				if ferr != nil {
					return ferr
				}
				defer func() { _ = f.Close() }()
				w = f
			}
			if werr := bench.WriteCSV(w, steps); werr != nil {
				return werr
			}
			return err
		},
	}
	f := c.Flags()
	f.StringVar(&address, "address", "http://localhost:7233", "server address")
	f.StringVar(&dbURL, "db-url", "postgres://df:df@localhost:5432/durableflow?sslmode=disable", "DurableFlow database (for measurements)")
	f.StringVar(&rates, "rates", "10,25,50,100,200", "comma-separated workflow starts per second")
	f.DurationVar(&cfg.Step, "step", 2*time.Minute, "load duration per rate")
	f.DurationVar(&cfg.Drain, "drain", time.Minute, "max wait after each step for runs to close")
	f.DurationVar(&cfg.PaymentWait, "payment-wait", 100*time.Millisecond, "payment's durable timer")
	f.Float64Var(&cfg.MinCompletion, "min-completion", 0.95, "stop when fewer runs than this complete within step + drain")
	f.StringVar(&cfg.Prefix, "prefix", "", "workflow ID prefix (default sweep-<time>)")
	f.StringVar(&out, "out", "", "CSV file (default stdout)")
	return c
}
