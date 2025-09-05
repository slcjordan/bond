package temporal

import (
	"github.com/slcjordan/bond"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func RegisterActivity[I, O any](c bond.Contract[I, O], w func(string) worker.Worker, handler bond.Handler[I, O]) {
	w(c.Queue()).RegisterActivityWithOptions(
		handler.Handle,
		activity.RegisterOptions{
			Name: c.Activity(),
		},
	)
}

func WorkflowStep[I, O any](c bond.Contract[I, O], opts workflow.ActivityOptions) func(workflow.Context, I) (O, error) {
	opts.TaskQueue = c.Queue()

	switch c.Strategy {
	case bond.Sync:
		return func(ctx workflow.Context, input I) (O, error) {
			ctx = workflow.WithActivityOptions(ctx, opts)
			var result O
			err := workflow.ExecuteActivity(ctx, c.Activity(), input).Get(ctx, &result)
			if err != nil {
				return result, err
			}
			return result, nil
		}
	case bond.Async:
		return func(ctx workflow.Context, input I) (O, error) {
			ctx = workflow.WithActivityOptions(ctx, opts)
			var result O
			workflow.ExecuteActivity(ctx, c.Activity(), input)
			return result, nil
		}
	}
	return nil
}
