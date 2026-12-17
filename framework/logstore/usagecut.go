package logstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The usage sync follows the logs with a cursor. Rows are read by insert order, never by timestamp: a row's
// timestamp is when its request started, and the batched log writer can insert it later than rows with newer
// timestamps, so a timestamp cut can miss it. Every log table the sync reads has its own insert-order number,
// inc_number, so a cut holds one number per table.
//
// GetUsageCut takes a cut N per table, the newest insert-order number handed out so far, and WaitUsageCut
// waits until every writer that could still commit a number at or below a cut has finished. After that every
// row with a number at or below its table's cut is committed and visible, and no lower number can appear.
// ReadUsageRows then reads the rows above the previous cut up to the new one (see usagecursor.go).
//
// On PostgreSQL every range is a range scan of the btree on inc_number of its table (idx_logs_inc_number and
// its siblings, see usageIndexes). Without the index the same read is a scan of the whole table, so
// CheckUsageIndexes refuses the sync until the indexes are valid.

// ErrUsageCutUnsupported says the store cannot split the read: its insert-order number is not assigned by
// the database. The usage sync cannot run on such a store.
var ErrUsageCutUnsupported = errors.New("the log store cannot split the usage read around an insert-order cut")

// UsageCut is an insert-order boundary of a split read, and the writers that had to finish before it was safe
// to read up to it.
type UsageCut struct {
	// Seq is the cut of each table, by table name: every row of the table with a number at or below it
	// belongs to the rounds read up to this cut.
	Seq     map[string]int64
	writers []string
}

const processingStatus = "processing"

// ErrUsageIndexNotReady says an index the usage sync reads through is missing or still being built.
var ErrUsageIndexNotReady = errors.New("the log index is still being built; try again when it is ready")

// usageIndexes is the btree on inc_number of each table the sync reads. They are built in the background after
// the migration that adds the columns (see performanceIndexes).
var usageIndexes = map[string]string{
	"logs":          "idx_logs_inc_number",
	"mcp_tool_logs": "idx_mcp_logs_inc_number",
	"relay_logs":    "idx_relay_logs_inc_number",
}

// ErrUsageSequenceCached says an inc_number sequence the sync reads has a cache above 1. With a cache, a
// session takes a block of numbers at once and hands them out later, so a number below the sequence's
// last_value can still appear in a row committed after the cut, and a range read would miss it.
var ErrUsageSequenceCached = errors.New("an inc_number sequence has a cache above 1, so the log cut is not safe; set its cache to 1")

// CheckUsageIndexes implements UsageCutReader. On PostgreSQL it looks every index of usageIndexes up in the
// catalog, in the current schema and on the table it belongs to, and fails unless each exists and is valid: a
// concurrent build that is running, or one that failed, leaves it missing or invalid. It also refuses a
// sequence with a cache (see ErrUsageSequenceCached). SQLite reads by rowid and needs no index.
func (s *RDBLogStore) CheckUsageIndexes(ctx context.Context) error {
	if s.db.Dialector.Name() != "postgres" {
		return nil
	}
	var notReady []string
	for _, source := range usageSources {
		name := usageIndexes[source.table]
		var ready bool
		err := s.db.WithContext(ctx).Raw(`SELECT COALESCE(bool_and(pi.indisvalid AND pi.indisready), false)
FROM pg_class pc
JOIN pg_index pi ON pi.indrelid = pc.oid
JOIN pg_class ic ON ic.oid = pi.indexrelid
WHERE pc.relnamespace = to_regnamespace(current_schema()) AND pc.relname = ? AND ic.relname = ?`, source.table, name).Row().Scan(&ready)
		if err != nil {
			return fmt.Errorf("failed to check index %s: %w", name, err)
		}
		if !ready {
			notReady = append(notReady, name)
		}
	}
	if len(notReady) > 0 {
		return fmt.Errorf("%w (missing or invalid: %s)", ErrUsageIndexNotReady, strings.Join(notReady, ", "))
	}
	for _, source := range usageSources {
		if err := s.checkUsageSequenceCache(ctx, source.table); err != nil {
			return err
		}
	}
	return nil
}

// checkUsageSequenceCache returns ErrUsageSequenceCached when the sequence behind table's inc_number caches
// more than one number per session. A table without such a sequence passes here and fails in GetUsageCut.
// It runs once, from CheckUsageIndexes at the start of a sync, not on every cut.
func (s *RDBLogStore) checkUsageSequenceCache(ctx context.Context, table string) error {
	var cache int64
	if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(max(seqcache), 1) FROM pg_sequence WHERE seqrelid = to_regclass(pg_get_serial_sequence(?, 'inc_number'))", table).Scan(&cache).Error; err != nil {
		return fmt.Errorf("failed to check the sequence cache of %s: %w", table, err)
	}
	if cache > 1 {
		return fmt.Errorf("%w (%s has cache %d)", ErrUsageSequenceCached, table, cache)
	}
	return nil
}

// GetUsageCut implements UsageCutReader. On PostgreSQL the cut of a table is the last value of the sequence
// behind its inc_number, and the writers are the transactions holding a row-exclusive lock on any of the
// tables: a writer takes that lock before it takes a number, so any transaction that took a number at or below
// a cut is listed. On SQLite the row id is the insert-order number, and the single writer needs no waiting.
func (s *RDBLogStore) GetUsageCut(ctx context.Context) (*UsageCut, error) {
	cut := &UsageCut{Seq: make(map[string]int64, len(usageSources))}
	switch s.db.Dialector.Name() {
	case "postgres":
		for _, source := range usageSources {
			var sequence string
			if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(pg_get_serial_sequence(?, 'inc_number'), '')", source.table).Scan(&sequence).Error; err != nil {
				return nil, err
			}
			if sequence == "" {
				return nil, ErrUsageCutUnsupported
			}
			var last struct {
				LastValue int64
				IsCalled  bool
			}
			// The sequence name comes from the catalog, already quoted where it needs to be.
			if err := s.db.WithContext(ctx).Raw("SELECT last_value, is_called FROM " + sequence).Scan(&last).Error; err != nil {
				return nil, err
			}
			if last.IsCalled {
				cut.Seq[source.table] = last.LastValue
			} else {
				cut.Seq[source.table] = 0
			}
		}
		if err := s.db.WithContext(ctx).Raw(`SELECT DISTINCT virtualtransaction FROM pg_locks
WHERE `+usageTablesLocked()+` AND mode = 'RowExclusiveLock' AND granted AND pid <> pg_backend_pid()`).Pluck("virtualtransaction", &cut.writers).Error; err != nil {
			return nil, err
		}
		return cut, nil
	case "sqlite":
		for _, source := range usageSources {
			var seq int64
			if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(MAX(rowid), 0) FROM " + source.table).Scan(&seq).Error; err != nil {
				return nil, err
			}
			cut.Seq[source.table] = seq
		}
		return cut, nil
	default:
		return nil, ErrUsageCutUnsupported
	}
}

// usageTablesLocked is the pg_locks condition that picks the locks on the tables the sync reads.
func usageTablesLocked() string {
	relations := make([]string, len(usageSources))
	for i, source := range usageSources {
		relations[i] = "'" + source.table + "'::regclass"
	}
	return "relation IN (" + strings.Join(relations, ", ") + ")"
}

// WaitUsageCut implements UsageCutReader.
func (s *RDBLogStore) WaitUsageCut(ctx context.Context, cut *UsageCut) error {
	if s.db.Dialector.Name() != "postgres" || len(cut.writers) == 0 {
		return nil
	}
	for {
		var running int64
		// The array goes to the driver as one parameter; gorm would expand a slice behind a ? into a list.
		if err := s.db.Statement.ConnPool.QueryRowContext(ctx, `SELECT count(*) FROM pg_locks
WHERE `+usageTablesLocked()+` AND mode = 'RowExclusiveLock' AND granted AND virtualtransaction = ANY($1::text[])`, cut.writers).Scan(&running); err != nil {
			return err
		}
		if running == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
