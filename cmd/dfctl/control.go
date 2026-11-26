package main

import (
	"fmt"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/spf13/cobra"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

func newSignalCmd(g *globals) *cobra.Command {
	var runID, input, requestID string
	cmd := &cobra.Command{
		Use:   "signal <workflow-id> <signal-name>",
		Short: "Send a signal to a running workflow",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			var payloads *dfv1.Payloads
			if input != "" {
				var err error
				if payloads, err = jsonPayloads([]string{input}); err != nil {
					return err
				}
			}
			if requestID == "" {
				requestID = uuid.NewString()
			}
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			_, err := g.client().SignalWorkflowExecution(ctx, connect.NewRequest(&dfv1.SignalWorkflowExecutionRequest{
				Namespace: g.namespace, Execution: &dfv1.WorkflowExecution{WorkflowId: args[0], RunId: runID},
				SignalName: args[1], Input: payloads, Identity: identity(), RequestId: requestID,
			}))
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Signaled %s with %s\n", args[0], args[1])
			return nil
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", "", "specific run (default: latest)")
	cmd.Flags().StringVar(&input, "input", "", "JSON value to send")
	cmd.Flags().StringVar(&requestID, "request-id", "", "idempotency key (default: random)")
	return cmd
}

func newCancelCmd(g *globals) *cobra.Command {
	var runID, reason string
	cmd := &cobra.Command{
		Use:   "cancel <workflow-id>",
		Short: "Ask a workflow to cancel (it runs its cleanup)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			_, err := g.client().RequestCancelWorkflowExecution(ctx, connect.NewRequest(&dfv1.RequestCancelWorkflowExecutionRequest{
				Namespace: g.namespace, Execution: &dfv1.WorkflowExecution{WorkflowId: args[0], RunId: runID},
				Reason: reason, Identity: identity(), RequestId: uuid.NewString(),
			}))
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Cancellation requested for %s\n", args[0])
			return nil
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", "", "specific run (default: latest)")
	cmd.Flags().StringVar(&reason, "reason", "", "why")
	return cmd
}

func newTerminateCmd(g *globals) *cobra.Command {
	var runID, reason string
	cmd := &cobra.Command{
		Use:   "terminate <workflow-id>",
		Short: "Close a workflow immediately (no cleanup runs)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.ctx(cmd.Context())
			defer cancel()
			_, err := g.client().TerminateWorkflowExecution(ctx, connect.NewRequest(&dfv1.TerminateWorkflowExecutionRequest{
				Namespace: g.namespace, Execution: &dfv1.WorkflowExecution{WorkflowId: args[0], RunId: runID},
				Reason: reason, Identity: identity(),
			}))
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Terminated %s\n", args[0])
			return nil
		},
	}
	cmd.Flags().StringVar(&runID, "run-id", "", "specific run (default: latest)")
	cmd.Flags().StringVar(&reason, "reason", "", "why (recorded in history)")
	return cmd
}
