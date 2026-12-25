package adminuifx

import (
	"context"
	"fmt"

	"github.com/nanostack-dev/pgkit/adminui"
	qpkg "github.com/nanostack-dev/pgkit/queue"
	"github.com/nanostack-dev/pgkit/workflow"
	"go.uber.org/fx"
)

type Params struct {
	fx.In

	Queue    *qpkg.Client
	Workflow *workflow.Client `optional:"true"`
}

type Options struct {
	StartServer bool
	Addr        string
	UIOptions   adminui.Options
}

func Module(opts Options) fx.Option {
	return fx.Module(
		"pgkit.adminui",
		fx.Provide(func(p Params) (*adminui.UI, error) {
			uiOptions := opts.UIOptions
			if uiOptions.Workflow == nil {
				uiOptions.Workflow = p.Workflow
			}
			return adminui.New(p.Queue, uiOptions)
		}),
		fx.Invoke(func(lc fx.Lifecycle, ui *adminui.UI, queue *qpkg.Client) {
			if !opts.StartServer {
				return
			}
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					listener, err := adminui.Listen(ctx, opts.Addr)
					if err != nil {
						return fmt.Errorf("pgkit adminui: listen: %w", err)
					}
					go func() {
						if err := ui.Serve(listener); err != nil {
							logger := opts.UIOptions.Logger
							if logger == nil {
								logger = queue.Logger()
							}
							logger.Error(context.Background(), "admin UI server stopped", map[string]any{"error": err.Error()})
						}
					}()
					return nil
				},
				OnStop: func(ctx context.Context) error {
					return ui.Shutdown(ctx)
				},
			})
		}),
	)
}
