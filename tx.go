package redis

import (
	"context"
	"errors"
)

// TxPipeline is a transactional pipeline.
type TxPipeline struct {
	Pipeline
}

var _ Cmdable = (*TxPipeline)(nil)

func (c *TxPipeline) Exec(ctx context.Context) ([]Cmder, error) {
	err := c.exec(ctx)
	return c.cmds, err
}

func (c *TxPipeline) exec(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.cmds) == 0 {
		return nil
	}

	cmds := c.cmds
	c.cmds = nil

	err := c.processTxPipeline(ctx, cmds)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			var failedIdx = -1
			for i, cmd := range cmds {
				if cmd.Err() != nil && (errors.Is(cmd.Err(), ctxErr) || errors.Is(cmd.Err(), err)) {
					failedIdx = i
					break
				}
			}
			if failedIdx == -1 {
				for _, cmd := range cmds {
					if cmd.Err() == nil {
						cmd.setErr(ctxErr)
					}
				}
			} else {
				for i := failedIdx + 1; i < len(cmds); i++ {
					if cmds[i].Err() == nil {
						cmds[i].setErr(ctxErr)
					}
				}
			}
		}
	}
	return err
}

func (c *TxPipeline) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	if err := fn(c); err != nil {
		return nil, err
	}
	return c.Exec(ctx)
}

var _ Pipeliner = (*TxPipeline)(nil)

func (c *Client) TxPipeline() TxPipeliner {
	pipe := TxPipeline{
		Pipeline: Pipeline{
			ctx: c.ctx,
		},
	}
	pipe.init()
	pipe.cmdable = pipe.Process
	pipe.statefulCmdable = pipe.Process
	pipe.processTxPipeline = c.processTxPipeline
	return &pipe
}

func (c *Client) TxPipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.TxPipeline().Pipelined(ctx, fn)
}