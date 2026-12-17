package logstore

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// usageTestStores returns the stores the usage cursor runs on: SQLite always, and PostgreSQL when the test
// database is reachable.
func usageTestStores(t *testing.T) map[string]*RDBLogStore {
	t.Helper()
	stores := map[string]*RDBLogStore{"sqlite": newTestSQLiteStore(t)}
	if db := trySetupPostgresDB(t); db != nil {
		for _, table := range []string{"mcp_tool_logs", "relay_logs", "agent_logs", "async_jobs", "webhook_deliveries", "logs"} {
			require.NoError(t, db.Exec("DROP TABLE IF EXISTS "+table+" CASCADE").Error)
		}
		require.NoError(t, db.Exec("CREATE TABLE IF NOT EXISTS migrations (id VARCHAR(255) PRIMARY KEY)").Error)
		require.NoError(t, db.Exec("DELETE FROM migrations").Error)
		require.NoError(t, triggerMigrations(context.Background(), db, testLogger{}))
		buildUsageIndexes(t, db)
		stores["postgres"] = &RDBLogStore{db: db, logger: testLogger{}}
	}
	return stores
}

// buildUsageIndexes builds the inc_number indexes the usage sync requires, from the same statements the
// background builder runs after boot.
func buildUsageIndexes(t *testing.T, db *gorm.DB) {
	t.Helper()
	built := 0
	for _, idx := range performanceIndexes {
		for _, name := range usageIndexes {
			if idx.name == name {
				require.NoError(t, db.Exec(idx.sql).Error)
				built++
			}
		}
	}
	require.Len(t, usageIndexes, built, "every index the sync checks is in performanceIndexes")
}

// usageRows builds and writes rows of the three tables the sync reads, all naming budget b1 and rate limit r1.
type usageRows struct {
	t     *testing.T
	store *RDBLogStore
}

// log writes an inference row.
func (u usageRows) log(id string, when time.Time, status string, cost float64, tokens int, metadata map[string]any) {
	u.t.Helper()
	require.NoError(u.t, u.store.Create(context.Background(), &Log{
		ID: id, Timestamp: when, Object: "chat.completion", Provider: "openai", Model: "m", Status: status,
		Cost: &cost, TotalTokens: tokens, BudgetIDsParsed: []string{"b1"}, RateLimitIDsParsed: []string{"r1"}, MetadataParsed: metadata,
	}))
}

// mcp writes a tool call row.
func (u usageRows) mcp(id string, when time.Time, status string, cost float64) {
	u.t.Helper()
	budgets, limits := `["b1"]`, `["r1"]`
	require.NoError(u.t, u.store.CreateMCPToolLog(context.Background(), &MCPToolLog{
		ID: id, Timestamp: when, ToolName: "t", ServerLabel: "s", Status: status, Cost: &cost, BudgetIDs: &budgets, RateLimitIDs: &limits, CreatedAt: when,
	}))
}

// relay writes a relay row of the given kind.
func (u usageRows) relay(id string, when time.Time, kind, status string, cost float64) {
	u.t.Helper()
	budgets, limits := `["b1"]`, `["r1"]`
	_, err := u.store.BatchCreateRelayLogsIfNotExists(context.Background(), []*RelayLog{{
		ID: id, RequestID: id, Timestamp: when, RelayName: "docs", Kind: kind, Status: status, Cost: &cost, BudgetIDs: &budgets, RateLimitIDs: &limits,
	}})
	require.NoError(u.t, err)
}

// counters lists b1 and r1's two windows, all starting at since.
func usageTestCounters(since time.Time) []UsageCounter {
	return []UsageCounter{
		{Kind: UsageBudget, ID: "b1", Since: since},
		{Kind: UsageRateLimitTokens, ID: "r1", Since: since},
		{Kind: UsageRateLimitRequests, ID: "r1", Since: since},
	}
}

// requireTotals checks what the totals hold for b1 and r1.
func requireTotals(t *testing.T, totals *UsageTotals, cost float64, tokens, requests int64, msg string) {
	t.Helper()
	got, _, ok := totals.Value(UsageBudget, "b1")
	require.True(t, ok)
	require.InDelta(t, cost, got, 1e-9, msg+": cost")
	got, _, _ = totals.Value(UsageRateLimitTokens, "r1")
	require.Equal(t, float64(tokens), got, msg+": tokens")
	got, _, _ = totals.Value(UsageRateLimitRequests, "r1")
	require.Equal(t, float64(requests), got, msg+": requests")
}

// TestUsageTotalsChunkedCatchUpAndTailAdvance checks that a catch-up that needs many chunks counts every row
// once, and that a later catch-up reads only the rows since, including a row whose timestamp is older than
// rows already read, as a request that started early but was logged late has.
func TestUsageTotalsChunkedCatchUpAndTailAdvance(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 7
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	since := now.Add(-48 * time.Hour)
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			for i := 0; i < 40; i++ {
				rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
			}
			for i := 0; i < 15; i++ {
				rows.mcp(fmt.Sprintf("m%d", i), now.Add(-time.Hour), "success", 0.25)
			}
			totals := NewUsageTotals(store, usageTestCounters(since))
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 55, totals.Rows())
			requireTotals(t, totals, 40*0.5+15*0.25, 400, 55, "first catch-up")

			lag, err := totals.Lag(context.Background())
			require.NoError(t, err)
			require.Zero(t, lag)

			// A row that started two hours ago and was logged now, and two new rows.
			rows.log("late", now.Add(-2*time.Hour), "success", 1, 5, nil)
			rows.log("new1", now, "success", 1, 5, nil)
			rows.mcp("newm", now, "success", 1)
			lag, err = totals.Lag(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 3, lag)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 58, totals.Rows(), "the second catch-up reads only the tail")
			requireTotals(t, totals, 40*0.5+15*0.25+3, 410, 58, "after the tail")

			// A catch-up with nothing new changes nothing.
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 58, totals.Rows())
			requireTotals(t, totals, 40*0.5+15*0.25+3, 410, 58, "idle catch-up")
		})
	}
}

// TestUsageTotalsProcessingRowsBecomeFinal checks that a row read while processing counts nothing, is read
// again on every catch-up, and counts exactly once when it completes, even though its insert-order number is
// below the cut the completion happened after.
func TestUsageTotalsProcessingRowsBecomeFinal(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("done", now.Add(-time.Minute), "success", 1, 10, nil)
			rows.log("slow", now.Add(-time.Minute), "processing", 0, 0, nil)
			rows.relay("rprocessing", now.Add(-time.Minute), RelayLogKindCall, "processing", 0)
			totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))

			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1, 10, 1, "processing rows count nothing")

			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1, 10, 1, "still nothing")

			cost := 2.0
			require.NoError(t, store.db.Exec("UPDATE logs SET status = 'success', cost = ?, total_tokens = 20 WHERE id = 'slow'", cost).Error)
			require.NoError(t, store.db.Exec("UPDATE relay_logs SET status = 'success', cost = 3 WHERE id = 'rprocessing'").Error)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1+2+3, 30, 3, "both completed")

			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 6, 30, 3, "a completed row is not counted twice")
		})
	}
}

// TestUsageTotalsWindowsAndRetire checks that a row counts for a counter only inside the counter's own
// window, that a counter that is not followed gets nothing, and that a retired counter stops counting.
func TestUsageTotalsWindowsAndRetire(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("before", now.Add(-30*time.Hour), "success", 1, 10, nil)
			rows.log("inside", now.Add(-10*time.Hour), "success", 2, 20, nil)
			totals := NewUsageTotals(store, []UsageCounter{
				{Kind: UsageBudget, ID: "b1", Since: now.Add(-48 * time.Hour)},
				{Kind: UsageRateLimitTokens, ID: "r1", Since: now.Add(-24 * time.Hour)},
				// r1's request window is not followed: it is shorter than a day, so the sync leaves it.
			})
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			cost, _, _ := totals.Value(UsageBudget, "b1")
			require.InDelta(t, 3.0, cost, 1e-9, "the budget window holds both rows")
			tokens, _, _ := totals.Value(UsageRateLimitTokens, "r1")
			require.EqualValues(t, 20, tokens, "the token window holds the row inside it only")
			_, _, ok := totals.Value(UsageRateLimitRequests, "r1")
			require.False(t, ok, "an unfollowed counter has no total")

			totals.Retire(UsageBudget, "b1")
			rows.log("later", now, "success", 5, 5, nil)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			_, _, ok = totals.Value(UsageBudget, "b1")
			require.False(t, ok, "a retired counter is gone")
			tokens, _, _ = totals.Value(UsageRateLimitTokens, "r1")
			require.EqualValues(t, 25, tokens)
		})
	}
}

// TestUsageTotalsRulesPerTable checks the rules of each table: failed tool calls are charged nothing, a
// relay reply counts a request whatever its status, a job settlement row adds cost and no request, and an
// inference row counts tokens on every status but a request on success only, minus the rows marked as
// already counted.
func TestUsageTotalsRulesPerTable(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("ok", now, "success", 1, 100, nil)
			rows.log("billed failure", now, "error", 0.5, 40, nil)
			rows.log("settlement", now, "success", 2, 50, map[string]any{MetadataSkipRequests: true})
			rows.log("stored run read", now, "success", 0, 70, map[string]any{MetadataSkipTokens: true})
			rows.mcp("tool ok", now, "success", 0.1)
			rows.mcp("tool failed", now, "error", 0)
			rows.relay("reply ok", now, RelayLogKindCall, "success", 0.2)
			rows.relay("reply failed", now, RelayLogKindCall, "error", 0)
			rows.relay("job settlement", now, "job", "success", 0.4)
			totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			// Requests: ok, stored run read (success rows), tool ok, both relay replies. The billed failure and
			// the failed tool call are no requests, the settlement row is marked, the job row is no reply.
			requireTotals(t, totals, 1+0.5+2+0+0.1+0+0.2+0+0.4, 100+40+50, 2+1+2, "per table")
		})
	}
}

// TestUsageTotalsDeletedProcessingRow checks that a processing row the log cleaner deleted stops being waited for.
func TestUsageTotalsDeletedProcessingRow(t *testing.T) {
	now := time.Now().UTC()
	store := newTestSQLiteStore(t)
	rows := usageRows{t, store}
	rows.log("gone", now, "processing", 0, 0, nil)
	totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Len(t, totals.processing["logs"], 1)
	require.NoError(t, store.db.Exec("DELETE FROM logs WHERE id = 'gone'").Error)
	_, err = totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Empty(t, totals.processing["logs"])
}

// BenchmarkUsageTotalsMemory measures what the coordinator holds for a run: the totals of 100k counters with
// IDs as long as the ones governance generates (a prefix and a UUID). It reports the heap each counter adds,
// so the memory of a run over N counters is N times that, plus the planning list the caller keeps.
func BenchmarkUsageTotalsMemory(b *testing.B) {
	const counters = 100_000
	since := time.Now().Add(-48 * time.Hour)
	for i := 0; i < b.N; i++ {
		list := make([]UsageCounter, counters)
		for n := range list {
			// A fresh string per counter, as the planner builds them from the config store.
			list[n] = UsageCounter{Kind: UsageKind(n % 3), ID: fmt.Sprintf("budget-%08x-%04x-%04x-%04x-%012x", n, n%65536, n%4096, n%255, n), Since: since}
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		totals := NewUsageTotals(nil, list)
		runtime.GC()
		runtime.ReadMemStats(&after)
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/counters, "bytes/counter")
		runtime.KeepAlive(totals)
		runtime.KeepAlive(list)
	}
}

// gatedReader holds ReadUsageRows before its second chunk until released, so a test can look at the totals
// while a CatchUp is still running.
type gatedReader struct {
	UsageCutReader
	reads   int
	atChunk chan struct{}
	release chan struct{}
}

// ReadUsageRows reads a chunk, except that it tells the test and waits before the second one, when the
// first is already counted.
func (g *gatedReader) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	g.reads++
	if g.reads == 2 {
		close(g.atChunk)
		<-g.release
	}
	return g.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// TestUsageTotalsReportsProgressDuringACatchUp checks that the rows passed are visible
// while a CatchUp is still reading, which is what lets the status move during the first long read.
func TestUsageTotalsReportsProgressDuringACatchUp(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newTestSQLiteStore(t)
	rows := usageRows{t, store}
	for i := 0; i < 50; i++ {
		rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
	}
	reader := &gatedReader{UsageCutReader: store, atChunk: make(chan struct{}), release: make(chan struct{})}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-48*time.Hour)))
	done := make(chan error, 1)
	go func() {
		_, err := totals.CatchUp(context.Background())
		done <- err
	}()
	<-reader.atChunk
	require.EqualValues(t, 10, totals.Rows(), "its rows are counted before the CatchUp returns")
	close(reader.release)
	require.NoError(t, <-done)
	require.EqualValues(t, 50, totals.Rows())
}

// TestUsageTotalsCountsRowsThatNameNoCounter checks the progress is in rows passed, not in rows that count
// for a counter: a range of rows that name nothing still moves it, so a long read over such logs does not
// look stuck.
func TestUsageTotalsCountsRowsThatNameNoCounter(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newTestSQLiteStore(t)
	for i := 0; i < 50; i++ {
		cost := 0.5
		require.NoError(t, store.Create(context.Background(), &Log{
			ID: fmt.Sprintf("plain%d", i), Timestamp: now.Add(-time.Hour), Object: "chat.completion", Provider: "openai", Model: "m", Status: "success", Cost: &cost, TotalTokens: 10,
		}))
	}
	reader := &gatedReader{UsageCutReader: store, atChunk: make(chan struct{}), release: make(chan struct{})}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-48*time.Hour)))
	done := make(chan error, 1)
	go func() {
		_, err := totals.CatchUp(context.Background())
		done <- err
	}()
	<-reader.atChunk
	require.EqualValues(t, 10, totals.Rows(), "the rows passed are counted though none names a counter")
	close(reader.release)
	require.NoError(t, <-done)
	requireTotals(t, totals, 0, 0, 0, "nothing counts")
}

// slowReader makes every chunk query take a fixed time.
type slowReader struct {
	UsageCutReader
	delay time.Duration
}

// ReadUsageRows reads a chunk after the delay.
func (s slowReader) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	time.Sleep(s.delay)
	return s.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// TestUsageTotalsPacedCatchUpRestsAfterEachChunk checks that a paced CatchUp takes about twice the time of
// its queries, and an unpaced one only the queries'.
func TestUsageTotalsPacedCatchUpRestsAfterEachChunk(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newTestSQLiteStore(t)
	rows := usageRows{t, store}
	for i := 0; i < 50; i++ {
		rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
	}
	elapsed := func(paced bool) time.Duration {
		totals := NewUsageTotals(slowReader{store, 40 * time.Millisecond}, usageTestCounters(now.Add(-48*time.Hour)))
		totals.SetPaced(paced)
		start := time.Now()
		_, err := totals.CatchUp(context.Background())
		require.NoError(t, err)
		return time.Since(start)
	}
	require.Less(t, elapsed(false), 340*time.Millisecond, "five chunks of 40ms")
	require.GreaterOrEqual(t, elapsed(true), 400*time.Millisecond, "each chunk is followed by a rest as long as its query")
}

// TestReadUnnumberedUsageRowsReadsOnlyTheTimestampRange checks that the rows a migration left without an
// insert-order number are read by timestamp: the rows before the window start and the numbered rows are left
// out, whatever the table holds. It runs on PostgreSQL only, since SQLite numbers every row.
func TestReadUnnumberedUsageRowsReadsOnlyTheTimestampRange(t *testing.T) {
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	now := time.Now().UTC().Truncate(time.Second)
	since := now.Add(-48 * time.Hour)
	rows := usageRows{t, store}
	// Rows written before the numbering existed: two inside the window, one before it.
	rows.log("legacy-old", now.Add(-100*time.Hour), "success", 1, 1, nil)
	rows.log("legacy-1", now.Add(-30*time.Hour), "success", 1, 1, nil)
	rows.log("legacy-2", now.Add(-29*time.Hour), "success", 1, 1, nil)
	require.NoError(t, store.db.Exec("UPDATE logs SET inc_number = NULL, created_at = timestamp").Error)
	// Rows written after it, numbered.
	rows.log("numbered-1", now.Add(-time.Hour), "success", 1, 1, nil)
	require.NoError(t, store.db.Exec("UPDATE logs SET created_at = timestamp WHERE id = 'numbered-1'").Error)

	got, err := store.ReadUnnumberedUsageRows(context.Background(), "logs", since)
	require.NoError(t, err)
	ids := make([]string, len(got))
	for i, row := range got {
		ids[i] = row.ID
	}
	require.ElementsMatch(t, []string{"legacy-1", "legacy-2"}, ids)
}
