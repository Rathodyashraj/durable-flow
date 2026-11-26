// Command dfctl is the DurableFlow CLI: start, describe and inspect runs.
//
//	dfctl start --type PaymentWorkflow --id order-1 --queue payments --input '{"amount":100}'
//	dfctl describe order-1
//	dfctl history order-1
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

func main() {
	if err := newRootCmd(os.Stdout, http.DefaultClient).Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "dfctl:", err)
		os.Exit(1)
	}
}

type globals struct {
	address   string
	namespace string
	timeout   time.Duration
	httpc     connect.HTTPClient
}

func (g *globals) client() dfv1connect.WorkflowServiceClient {
	return dfv1connect.NewWorkflowServiceClient(g.httpc, strings.TrimRight(g.address, "/"))
}

func (g *globals) ctx(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, g.timeout)
}

func newRootCmd(out io.Writer, httpc connect.HTTPClient) *cobra.Command {
	g := &globals{httpc: httpc}
	root := &cobra.Command{
		Use:           "dfctl",
		Short:         "DurableFlow command-line client",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(out)
	defAddr := os.Getenv("DF_ADDRESS")
	if defAddr == "" {
		defAddr = "http://localhost:7233"
	}
	root.PersistentFlags().StringVar(&g.address, "address", defAddr, "server URL (env DF_ADDRESS)")
	root.PersistentFlags().StringVarP(&g.namespace, "namespace", "n", "default", "namespace")
	root.PersistentFlags().DurationVar(&g.timeout, "timeout", 10*time.Second, "RPC timeout")

	root.AddCommand(newStartCmd(g), newDescribeCmd(g), newListCmd(g), newHistoryCmd(g),
		newSignalCmd(g), newCancelCmd(g), newTerminateCmd(g))
	return root
}

// ---- start ----

func newStartCmd(g *globals) *cobra.Command {
	var (
		wfType, wfID, queue, requestID string
		inputs                         []string
		runTimeout, wftTimeout         time.Duration
	)
	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start a workflow execution",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payloads, err := jsonPayloads(inputs)
			if err != nil {
				return err
			}
			if requestID == "" {
				requestID = uuid.NewString()
			}
			req := &dfv1.StartWorkflowExecutionRequest{
				Namespace:    g.namespace,
				WorkflowId:   wfID,
				WorkflowType: wfType,
				TaskQueue:    queue,
				Input:        payloads,
				RequestId:    requestID,
				Identity:     identity(),
			}
			if runTimeout > 0 {
				req.RunTimeout = durationpb.New(runTimeout)
			}
			if wftTimeout > 0 {
				req.WorkflowTaskTimeout = durationpb.New(wftTimeout)
			}
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			res, err := g.client().StartWorkflowExecution(ctx, connect.NewRequest(req))
			if err != nil {
				return err
			}
			verb := "Started"
			if !res.Msg.Started {
				verb = "Already started (same request ID)"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s: workflow_id=%s run_id=%s\n", verb, wfID, res.Msg.RunId)
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&wfType, "type", "", "workflow type (required)")
	f.StringVar(&wfID, "id", "", "workflow ID (required)")
	f.StringVar(&queue, "queue", "", "task queue (required)")
	f.StringArrayVar(&inputs, "input", nil, "JSON argument; repeat for multiple arguments")
	f.DurationVar(&runTimeout, "run-timeout", 0, "run timeout, e.g. 1h (0 = none)")
	f.DurationVar(&wftTimeout, "wft-timeout", 0, "workflow task timeout (0 = server default)")
	f.StringVar(&requestID, "request-id", "", "idempotency key (default: random)")
	for _, name := range []string{"type", "id", "queue"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}

func jsonPayloads(inputs []string) (*dfv1.Payloads, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	ps := &dfv1.Payloads{}
	for i, in := range inputs {
		if !json.Valid([]byte(in)) {
			return nil, fmt.Errorf("--input #%d is not valid JSON: %s", i+1, in)
		}
		ps.Payloads = append(ps.Payloads, &dfv1.Payload{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     []byte(in),
		})
	}
	return ps, nil
}

func identity() string {
	host, _ := os.Hostname()
	return fmt.Sprintf("dfctl@%s", host)
}

// ---- describe ----

func newDescribeCmd(g *globals) *cobra.Command {
	var runID string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "describe <workflow-id>",
		Short: "Show the current state of a run",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			res, err := g.client().DescribeWorkflowExecution(ctx, connect.NewRequest(&dfv1.DescribeWorkflowExecutionRequest{
				Namespace: g.namespace,
				Execution: &dfv1.WorkflowExecution{WorkflowId: args[0], RunId: runID},
			}))
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			info := res.Msg.Info
			if asJSON {
				return printJSON(out, res.Msg)
			}
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintf(tw, "Workflow ID:\t%s\n", info.Execution.WorkflowId)
			fmt.Fprintf(tw, "Run ID:\t%s\n", info.Execution.RunId)
			fmt.Fprintf(tw, "Type:\t%s\n", info.WorkflowType)
			fmt.Fprintf(tw, "Task queue:\t%s\n", info.TaskQueue)
			fmt.Fprintf(tw, "Status:\t%s\n", statusName(info.Status))
			fmt.Fprintf(tw, "Started:\t%s\n", fmtTime(info.StartTime.AsTime()))
			if info.CloseTime != nil {
				fmt.Fprintf(tw, "Closed:\t%s\n", fmtTime(info.CloseTime.AsTime()))
			}
			fmt.Fprintf(tw, "History length:\t%d\n", info.HistoryLength)
			if err := tw.Flush(); err != nil {
				return err
			}
			if acts := res.Msg.GetPendingActivities(); len(acts) > 0 {
				fmt.Fprintln(out, "\nPending activities:")
				tw = tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
				fmt.Fprintln(tw, "  SCHEDULED\tTYPE\tSTATE\tATTEMPT\tWORKER\tLAST HEARTBEAT\tLAST FAILURE")
				for _, a := range acts {
					hb := "-"
					if a.LastHeartbeatTime != nil {
						hb = fmtTime(a.LastHeartbeatTime.AsTime())
					}
					fmt.Fprintf(tw, "  %d\t%s\t%s\t%d\t%s\t%s\t%s\n", a.ScheduledEventId, a.ActivityType, a.State, a.Attempt,
						orDash(a.LastWorkerIdentity), hb, orDash(a.GetLastFailure().GetMessage()))
				}
				return tw.Flush()
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", "", "specific run (default: latest)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// ---- list ----

func newListCmd(g *globals) *cobra.Command {
	var (
		status, prefix string
		limit          int
		asJSON         bool
	)
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List runs, newest first",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			req := &dfv1.ListWorkflowExecutionsRequest{Namespace: g.namespace, WorkflowIdPrefix: prefix, PageSize: int32(limit)}
			if status != "" {
				v, ok := dfv1.WorkflowExecutionStatus_value["WORKFLOW_EXECUTION_STATUS_"+strings.ToUpper(status)]
				if !ok {
					return fmt.Errorf("unknown status %q (running, completed, failed, canceled, terminated, timed_out)", status)
				}
				req.Status = dfv1.WorkflowExecutionStatus(v)
			}
			res, err := g.client().ListWorkflowExecutions(ctx, connect.NewRequest(req))
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if asJSON {
				return printJSON(out, res.Msg)
			}
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "WORKFLOW ID\tTYPE\tSTATUS\tSTARTED\tEVENTS")
			for _, x := range res.Msg.GetExecutions() {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\n", x.Execution.WorkflowId, x.WorkflowType, statusName(x.Status),
					fmtTime(x.StartTime.AsTime()), x.HistoryLength)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().StringVar(&status, "status", "", "only runs with this status")
	cmd.Flags().StringVar(&prefix, "prefix", "", "only workflow IDs with this prefix")
	cmd.Flags().IntVar(&limit, "limit", 20, "maximum runs to show")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

func statusName(s dfv1.WorkflowExecutionStatus) string {
	return strings.TrimPrefix(s.String(), "WORKFLOW_EXECUTION_STATUS_")
}

// ---- history ----

func newHistoryCmd(g *globals) *cobra.Command {
	var runID string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "history <workflow-id>",
		Short: "Print a run's event history",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			all := &dfv1.GetWorkflowExecutionHistoryResponse{}
			var token []byte
			for {
				ctx, cancel := g.ctx(cmd.Context())
				res, err := g.client().GetWorkflowExecutionHistory(ctx, connect.NewRequest(&dfv1.GetWorkflowExecutionHistoryRequest{
					Namespace:     g.namespace,
					Execution:     &dfv1.WorkflowExecution{WorkflowId: args[0], RunId: runID},
					NextPageToken: token,
				}))
				cancel()
				if err != nil {
					return err
				}
				all.Execution = res.Msg.Execution
				all.Events = append(all.Events, res.Msg.Events...)
				if token = res.Msg.NextPageToken; len(token) == 0 {
					break
				}
			}
			out := cmd.OutOrStdout()
			if asJSON {
				return printJSON(out, all)
			}
			fmt.Fprintf(out, "workflow_id=%s run_id=%s\n\n", all.Execution.GetWorkflowId(), all.Execution.GetRunId())
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "ID\tTIME\tTYPE\tDETAILS")
			for _, ev := range all.Events {
				fmt.Fprintf(tw, "%d\t%s\t%s\t%s\n", ev.EventId, fmtTime(ev.EventTime.AsTime()),
					state.EventType(ev), eventDetails(ev))
			}
			return tw.Flush()
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", "", "specific run (default: latest)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

func fmtTime(t time.Time) string { return t.Local().Format("2006-01-02 15:04:05.000") }

func printJSON(w io.Writer, m proto.Message) error {
	b, err := protojson.MarshalOptions{Multiline: true, Indent: "  "}.Marshal(m)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(b))
	return err
}
