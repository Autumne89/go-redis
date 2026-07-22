package redis

import (
	"context"
	"errors"
	"sync"
)

type Pipeline struct {
	cmdable
	statefulCmdable

	ctx context.Context

	mu   sync.Mutex
	cmds []Cmder

	processPipeline   func(context.Context, []Cmder) error
	processTxPipeline func(context.Context, []Cmder) error
}

func (c *Pipeline) init() {
	c.cmdable = c.Process
	c.statefulCmdable = c.Process
}

func (c *Pipeline) Process(ctx context.Context, cmd Cmder) error {
	c.mu.Lock()
	c.cmds = append(c.cmds, cmd)
	c.mu.Unlock()
	return nil
}

func (c *Pipeline) Close() error {
	return nil
}

func (c *Pipeline) Discard() {
	c.mu.Lock()
	c.cmds = c.cmds[:0]
	c.mu.Unlock()
}

func (c *Pipeline) Exec(ctx context.Context) ([]Cmder, error) {
	err := c.exec(ctx)
	return c.cmds, err
}

func (c *Pipeline) exec(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.cmds) == 0 {
		return nil
	}

	cmds := c.cmds
	c.cmds = nil

	err := c.processPipeline(ctx, cmds)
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

func (c *Pipeline) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	if err := fn(c); err != nil {
		return nil, err
	}
	return c.Exec(ctx)
}

var _ Pipeliner = (*Pipeline)(nil)

func (c *Client) Pipeline() Pipeliner {
	pipe := Pipeline{
		ctx: c.ctx,
	}
	pipe.init()
	pipe.processPipeline = c.processPipeline
	pipe.processTxPipeline = c.processTxPipeline
	return &pipe
}

func (c *Client) Pipelined(ctx context.Context, fn func(Pipeliner) error) ([]Cmder, error) {
	return c.Pipeline().Pipelined(ctx, fn)
}