package redis

import (
	"context"
	"errors"
	"testing"
)

func TestPipelineContextCancellation(t *testing.T) {
	client := NewClient(&Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	t.Run("Pipeline", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		pipe := client.Pipeline()
		for i := 0; i < 100; i++ {
			pipe.Ping(ctx)
		}
		cancel()

		cmds, err := pipe.Exec(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		for i, cmd := range cmds {
			if cmd.Err() == nil {
				t.Errorf("command %d: expected error, got nil", i)
			} else if !errors.Is(cmd.Err(), context.Canceled) {
				t.Errorf("command %d: expected context.Canceled, got %v", i, cmd.Err())
			}
		}
	})

	t.Run("TxPipeline", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		pipe := client.TxPipeline()
		for i := 0; i < 100; i++ {
			pipe.Ping(ctx)
		}
		cancel()

		cmds, err := pipe.Exec(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		for i, cmd := range cmds {
			if cmd.Err() == nil {
				t.Errorf("command %d: expected error, got nil", i)
			} else if !errors.Is(cmd.Err(), context.Canceled) {
				t.Errorf("command %d: expected context.Canceled, got %v", i, cmd.Err())
			}
		}
	})
}