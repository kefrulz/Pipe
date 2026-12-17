package logging

import (
	"context"
	"errors"

	"github.com/maximhq/bifrost/framework/logstore"
)

// releaseUsageClaim ends a parked row's hold on its request's usage claim. It is safe to call more than once.
func releaseUsageClaim(row *logstore.Log) {
	if row == nil || row.UsageClaim == nil {
		return
	}
	claim := row.UsageClaim
	row.UsageClaim = nil
	claim.Unpark()
}

// FlushWrites returns once every entry queued before the call has been written
// to the log store. A governance usage sync calls it after a freeze drained the
// tickets, when every charged request has queued its row. It queues a marker behind them and makes the batch writer
// flush at once instead of waiting for its interval.
func (p *LoggerPlugin) FlushWrites(ctx context.Context) error {
	if p.closed.Load() {
		return errors.New("logging plugin is closed")
	}
	flushed := make(chan struct{})
	select {
	case p.writeQueue <- &writeQueueEntry{flushed: flushed}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-flushed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
