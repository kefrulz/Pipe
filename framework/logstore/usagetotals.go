package logstore

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

// UsageKind is the kind of counter a usage sync rebuilds. A rate limit has two independent windows, so its
// token window and its request window are two counters.
type UsageKind uint8

const (
	// UsageBudget is a budget's spend.
	UsageBudget UsageKind = iota
	// UsageRateLimitTokens is a rate limit's token window.
	UsageRateLimitTokens
	// UsageRateLimitRequests is a rate limit's request window.
	UsageRateLimitRequests
)

// UsageCounter names one counter the totals follow and the start of its current window. A row counts for a
// counter only when its timestamp is not older than Since.
type UsageCounter struct {
	Kind  UsageKind
	ID    string
	Since time.Time
}

// usageTotal is the running total of one counter.
type usageTotal struct {
	// since is the window start as Unix nanoseconds.
	since int64
	value float64
}

// UsageTotals follows the logs for a fixed set of counters and keeps what the logs say each of them is.
//
// It is the coordinator's log cursor. CatchUp moves it to a new cut: it reads, table by table, every row
// numbered above the previous cut up to the new one, in chunks of UsageChunkSpan numbers, and adds each
// row to the counters it names. A row still processing is remembered by id and read again on every later
// CatchUp until it is final, because the request that owns it updates it in place and so its number stays
// below the cut. Between CatchUps the totals do not move, so a batch of counters can be read from them at
// the moment a CatchUp ended.
//
// Memory is one map entry per counter (see BenchmarkUsageTotalsMemory), built once for a run and dropped
// with the value. Retire takes a counter out once its batch is committed.
type UsageTotals struct {
	reader UsageCutReader
	// since is the oldest window start of any counter, which bounds what the database reads.
	since time.Time

	// totals holds one map per kind, keyed by counter ID.
	totals [3]map[string]usageTotal

	// started says the unnumbered rows were read. after is the number each table was read up to.
	started bool
	after   map[string]int64
	// processing holds, per table, the ids of rows that were still processing when read.
	processing map[string]map[string]struct{}
	// paced makes CatchUp rest after each chunk for as long as the chunk's query took, so the read never
	// keeps one database backend busy all the time. The owner sets it between CatchUps.
	paced bool
	// rows counts the insert-order numbers the cursor has passed, whether or not their rows name a counter.
	// It is atomic because the coordinator's status refresher reads it while a CatchUp is still running.
	rows atomic.Int64
}

// NewUsageTotals returns totals for counters, read through reader. A counter listed twice keeps its last window.
func NewUsageTotals(reader UsageCutReader, counters []UsageCounter) *UsageTotals {
	t := &UsageTotals{
		reader:     reader,
		after:      make(map[string]int64, len(usageSources)),
		processing: make(map[string]map[string]struct{}, len(usageSources)),
	}
	for kind := range t.totals {
		t.totals[kind] = make(map[string]usageTotal)
	}
	for _, counter := range counters {
		t.totals[counter.Kind][counter.ID] = usageTotal{since: counter.Since.UnixNano()}
		if t.since.IsZero() || counter.Since.Before(t.since) {
			t.since = counter.Since
		}
	}
	return t
}

// SetPaced turns the pacing of CatchUp on or off. It must not be called while a CatchUp runs. A read that
// sits in a freeze stays unpaced, since the freeze has to be short.
func (t *UsageTotals) SetPaced(paced bool) { t.paced = paced }

// UsageProgress says what a CatchUp read.
type UsageProgress struct {
	// Cut is the insert-order number each table was read up to.
	Cut map[string]int64
}

// CatchUp moves the cursor to a new cut and adds every row up to it. It returns once no row at or below
// the cut is unread. A cut is taken before the rows are read and its writers are waited for, so no row
// with a lower number can still appear.
func (t *UsageTotals) CatchUp(ctx context.Context) (*UsageProgress, error) {
	progress := &UsageProgress{}
	if !t.started {
		for _, table := range UsageTables() {
			rows, err := t.reader.ReadUnnumberedUsageRows(ctx, table, t.since)
			if err != nil {
				return nil, err
			}
			t.add(table, rows)
			t.rows.Add(int64(len(rows)))
		}
		t.started = true
	}
	cut, err := t.reader.GetUsageCut(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to take the log cut: %w", err)
	}
	if err := t.reader.WaitUsageCut(ctx, cut); err != nil {
		return nil, fmt.Errorf("log writers did not finish before the cut: %w", err)
	}
	for _, table := range UsageTables() {
		for t.after[table] < cut.Seq[table] {
			queryStart := time.Now()
			rows, reached, err := t.reader.ReadUsageRows(ctx, table, t.after[table], cut.Seq[table], t.since)
			if err != nil {
				return nil, err
			}
			if t.paced {
				select {
				case <-ctx.Done():
				case <-time.After(time.Since(queryStart)):
				}
			}
			t.add(table, rows)
			passed := reached - t.after[table]
			t.rows.Add(passed)
			t.after[table] = reached
			if err := ctx.Err(); err != nil {
				return nil, context.Cause(ctx)
			}
		}
		if err := t.settleProcessing(ctx, table); err != nil {
			return nil, err
		}
	}
	progress.Cut = cut.Seq
	return progress, nil
}

// settleProcessing reads the rows of table that were processing when read, and adds the ones that are final now.
func (t *UsageTotals) settleProcessing(ctx context.Context, table string) error {
	pending := t.processing[table]
	if len(pending) == 0 {
		return nil
	}
	ids := make([]string, 0, len(pending))
	for id := range pending {
		ids = append(ids, id)
	}
	rows, err := t.reader.ReadUsageRowsByID(ctx, table, ids)
	if err != nil {
		return err
	}
	// A row the database no longer returns was deleted, such as by the log cleaner, and counts nothing.
	delete(t.processing, table)
	t.add(table, rows)
	return nil
}

// add adds final rows to their counters and sets processing rows aside.
func (t *UsageTotals) add(table string, rows []UsageRow) {
	for _, row := range rows {
		if row.Processing {
			if t.processing[table] == nil {
				t.processing[table] = make(map[string]struct{})
			}
			t.processing[table][row.ID] = struct{}{}
			continue
		}
		stamp := row.Timestamp.UnixNano()
		if row.Cost != 0 {
			t.addTo(UsageBudget, row.BudgetIDs, stamp, row.Cost)
		}
		if row.Tokens != 0 {
			t.addTo(UsageRateLimitTokens, row.RateLimitIDs, stamp, float64(row.Tokens))
		}
		if row.Requests != 0 {
			t.addTo(UsageRateLimitRequests, row.RateLimitIDs, stamp, float64(row.Requests))
		}
	}
}

// addTo adds value to each named counter of a kind whose window the row falls in.
func (t *UsageTotals) addTo(kind UsageKind, ids []string, stamp int64, value float64) {
	counters := t.totals[kind]
	for _, id := range ids {
		if total, ok := counters[id]; ok && stamp >= total.since {
			total.value += value
			counters[id] = total
		}
	}
}

// Lag is how many rows have been numbered since the last CatchUp, across the tables: how far the cursor is
// behind the head of the logs. Gaps in the numbering make it an upper bound.
func (t *UsageTotals) Lag(ctx context.Context) (int64, error) {
	head, err := t.reader.GetUsageCut(ctx)
	if err != nil {
		return 0, err
	}
	var lag int64
	for _, table := range UsageTables() {
		lag += max(head.Seq[table]-t.after[table], 0)
	}
	return lag, nil
}

// Value returns what the logs say a counter is for its window, and whether the counter is followed.
func (t *UsageTotals) Value(kind UsageKind, id string) (value float64, since time.Time, ok bool) {
	total, ok := t.totals[kind][id]
	return total.value, time.Unix(0, total.since), ok
}

// Retire stops following a counter, so rows read from now on do not count for it and its entry is freed.
func (t *UsageTotals) Retire(kind UsageKind, id string) {
	delete(t.totals[kind], id)
}

// Rows is how many log rows the cursor has passed in all, including those of a CatchUp still running. It
// counts every row of the ranges read, not only the ones that name a counter.
func (t *UsageTotals) Rows() int64 { return t.rows.Load() }
