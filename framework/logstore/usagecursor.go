package logstore

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/bytedance/sonic"
)

// UsageRow is what one log row adds to the counters it names, with the table's usage rules already applied
// (see usageSources and usageSourceRow): cost goes to the budgets, tokens to the token windows of the rate
// limits, requests to their request windows. A row still processing carries nothing yet; it is read again by
// id, and by then its usage is final.
type UsageRow struct {
	Table        string
	ID           string
	Timestamp    time.Time
	Processing   bool
	Cost         float64
	Tokens       int64
	Requests     int64
	BudgetIDs    []string
	RateLimitIDs []string
}

// UsageCutReader is implemented by stores that can follow the usage logs by insert order. The cursor's
// owner holds a cut per table: it reads the rows above the previous cut up to a new one, in chunks, and
// reads the rows still processing again by id.
type UsageCutReader interface {
	// CheckUsageIndexes returns ErrUsageIndexNotReady when a range read would scan a whole table, because an
	// index on inc_number is missing or still being built. The sync does not start until it returns nil.
	CheckUsageIndexes(ctx context.Context) error
	// GetUsageCut takes a cut and notes the writers to wait for.
	GetUsageCut(ctx context.Context) (*UsageCut, error)
	// WaitUsageCut returns once every writer noted by GetUsageCut has finished, or ctx ends.
	WaitUsageCut(ctx context.Context, cut *UsageCut) error
	// ReadUsageRows reads the rows of table numbered above after, up to a chunk of at most UsageChunkSpan
	// numbers and never past upTo, that carry budget or rate limit ids and are not older than since (the
	// zero time reads all). It returns the number the read reached: the caller continues from there until it
	// equals upTo. Only the columns the usage rules need are read.
	ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) (rows []UsageRow, reached int64, err error)
	// ReadUnnumberedUsageRows reads the rows with no insert-order number, which a migration left on the rows
	// written before the column existed. They are older than any cut, so they are read once, at the start, by
	// timestamp range and never by a scan for the missing number.
	ReadUnnumberedUsageRows(ctx context.Context, table string, since time.Time) ([]UsageRow, error)
	// ReadUsageRowsByID reads the rows with the given ids, which were processing when they were first read.
	ReadUsageRowsByID(ctx context.Context, table string, ids []string) ([]UsageRow, error)
}

// UsageChunkSpan is how many insert-order numbers one ReadUsageRows covers. Gaps in the numbering make a
// chunk smaller, never larger, so it bounds the rows one read holds in memory. It is a variable so a test
// can force several chunks from few rows.
var UsageChunkSpan int64 = 20000

// usageByIDChunk bounds the ids of one lookup of rows by id.
const usageByIDChunk = 500

// UsageTables lists the log tables the usage rules read.
func UsageTables() []string {
	tables := make([]string, len(usageSources))
	for i, source := range usageSources {
		tables[i] = source.table
	}
	return tables
}

// usageSourceOf returns the usage rules of a table.
func usageSourceOf(table string) (usageSource, error) {
	for _, source := range usageSources {
		if source.table == table {
			return source, nil
		}
	}
	return usageSource{}, fmt.Errorf("%s is not a table the usage sync reads", table)
}

// usageRecord is one row as the database returns it for the usage rules.
type usageRecord struct {
	ID           string
	Timestamp    time.Time
	Status       string
	Cost         float64
	TotalTokens  int64
	BudgetIDs    string
	RateLimitIDs string
	IsRequest    int
	SkipRequests int
	SkipTokens   int
}

// usageSelect is the select list for a source: the columns of usageRecord and nothing else, so a chunk never
// pulls the request and response bodies. The marker checks run in the database for the same reason.
func usageSelect(source usageSource) string {
	tokens := "0"
	if source.hasTokens {
		tokens = "COALESCE(total_tokens, 0)"
	}
	skipRequests, skipTokens := "0", "0"
	if source.markers {
		skipRequests = "CASE WHEN COALESCE(metadata, '') LIKE '%\"" + MetadataSkipRequests + "\":true%' THEN 1 ELSE 0 END"
		skipTokens = "CASE WHEN COALESCE(metadata, '') LIKE '%\"" + MetadataSkipTokens + "\":true%' THEN 1 ELSE 0 END"
	}
	return fmt.Sprintf("id, timestamp, status, COALESCE(cost, 0) AS cost, %s AS total_tokens, COALESCE(budget_ids, '') AS budget_ids, COALESCE(rate_limit_ids, '') AS rate_limit_ids, CASE WHEN %s = '%s' THEN 1 ELSE 0 END AS is_request, %s AS skip_requests, %s AS skip_tokens",
		tokens, source.requestColumn, source.requestValue, skipRequests, skipTokens)
}

// usageAttributed is the row condition for rows that name at least one counter.
const usageAttributed = "(COALESCE(budget_ids, '') NOT IN ('', '[]') OR COALESCE(rate_limit_ids, '') NOT IN ('', '[]'))"

// ReadUsageRows implements UsageCutReader.
func (s *RDBLogStore) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, 0, err
	}
	reached := min(after+UsageChunkSpan, upTo)
	if reached <= after {
		return nil, upTo, nil
	}
	column, err := s.insertOrderColumn()
	if err != nil {
		return nil, 0, err
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s > ? AND %s <= ? AND %s", usageSelect(source), table, column, column, usageAttributed)
	args := []any{after, reached}
	query, args = s.sinceCondition(query, args, since)
	rows, err := s.scanUsageRows(ctx, source, query+" ORDER BY "+column, args)
	return rows, reached, err
}

// ReadUnnumberedUsageRows implements UsageCutReader. SQLite numbers every row by its rowid, so it has none.
//
// On PostgreSQL the rows with no number are the ones written before the column existed. Nothing new is
// inserted among them, so they are read by timestamp, from since up to the moment the numbered rows begin,
// and never by scanning for the missing number: the timestamp index bounds the read, however many rows the
// table holds. The first numbered row is the lowest number, found through the inc_number index. Its insertion
// time bounds every unnumbered row, because a row's timestamp is when its request started and is never
// later than when the row was inserted. The inc_number condition stays as a filter, so a numbered row in
// the range is skipped. A table with no numbered row at all is unnumbered whole and is read from since.
func (s *RDBLogStore) ReadUnnumberedUsageRows(ctx context.Context, table string, since time.Time) ([]UsageRow, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, err
	}
	if s.db.Dialector.Name() != "postgres" {
		return nil, nil
	}
	var firstNumbered []struct{ InsertedAt time.Time }
	if err := s.db.WithContext(ctx).Raw(fmt.Sprintf("SELECT COALESCE(created_at, timestamp) AS inserted_at FROM %s WHERE inc_number IS NOT NULL ORDER BY inc_number LIMIT 1", table)).Scan(&firstNumbered).Error; err != nil {
		return nil, fmt.Errorf("failed to find where the numbered %s rows begin: %w", table, err)
	}
	// COALESCE keeps the condition off the inc_number index, which would read every unnumbered row to
	// apply the timestamp bound, and on the timestamp index, which reads only the range.
	query := fmt.Sprintf("SELECT %s FROM %s WHERE COALESCE(inc_number, -1) = -1 AND %s", usageSelect(source), table, usageAttributed)
	var args []any
	if len(firstNumbered) > 0 {
		if !since.IsZero() && firstNumbered[0].InsertedAt.Before(since) {
			return nil, nil
		}
		query += " AND timestamp <= ?"
		args = append(args, firstNumbered[0].InsertedAt)
	}
	query, args = s.sinceCondition(query, args, since)
	return s.scanUsageRows(ctx, source, query, args)
}

// ReadUsageRowsByID implements UsageCutReader.
func (s *RDBLogStore) ReadUsageRowsByID(ctx context.Context, table string, ids []string) ([]UsageRow, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, err
	}
	var out []UsageRow
	for start := 0; start < len(ids); start += usageByIDChunk {
		chunk := ids[start:min(start+usageByIDChunk, len(ids))]
		rows, err := s.scanUsageRows(ctx, source, fmt.Sprintf("SELECT %s FROM %s WHERE id IN ?", usageSelect(source), table), []any{chunk})
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

// insertOrderColumn is the column that numbers rows in insert order: inc_number on PostgreSQL, the rowid on SQLite.
func (s *RDBLogStore) insertOrderColumn() (string, error) {
	switch s.db.Dialector.Name() {
	case "postgres":
		return "inc_number", nil
	case "sqlite":
		return "rowid", nil
	}
	return "", ErrUsageCutUnsupported
}

// sinceCondition adds the timestamp bound on PostgreSQL, where it spares the rows of windows that began later.
// SQLite keeps timestamps as text in whatever offset the writer had, so the caller's per-counter check alone is exact there.
func (s *RDBLogStore) sinceCondition(query string, args []any, since time.Time) (string, []any) {
	if since.IsZero() || s.db.Dialector.Name() != "postgres" {
		return query, args
	}
	return query + " AND timestamp >= ?", append(args, since)
}

// scanUsageRows runs a usage query and applies the table's usage rules to each row.
func (s *RDBLogStore) scanUsageRows(ctx context.Context, source usageSource, query string, args []any) ([]UsageRow, error) {
	var records []usageRecord
	if err := s.db.WithContext(ctx).Raw(query, args...).Scan(&records).Error; err != nil {
		return nil, fmt.Errorf("failed to read %s usage rows: %w", source.table, err)
	}
	rows := make([]UsageRow, len(records))
	for i, record := range records {
		rows[i] = usageSourceRow(source, record)
	}
	return rows, nil
}

// usageSourceRow applies the usage rules of a source to one row. They follow what governance charges
// (tracker.go UpdateUsage, fed by the post hooks of plugins/governance), per source:
//   - logs: cost and tokens are charged for a request that succeeded and for a failed or cancelled one the
//     provider still billed, and the logging plugin writes that billed cost and those tokens on the row, so
//     every row counts, whatever its status. A request counts for success only. A row marked
//     MetadataSkipRequests (an interaction settlement) counts no request, and a row marked MetadataSkipTokens
//     (a read of a stored run) counts no tokens.
//   - mcp_tool_logs: a tool call is counted and costed on success only. A failed call is charged nothing,
//     and its row carries no cost.
//   - relay_logs: every reply counts one request, success or not, and carries its cost. Governance records
//     the ids only for a reply, so a row with ids is a counted reply. A job settlement row adds cost and no
//     request. No tokens.
//
// Known gaps, where a row cannot say what governance did: a fallback chain charges each attempt but logs
// one row, and a live session counts its first unit only and logs one row. A change to what governance
// charges needs the same change here.
func usageSourceRow(source usageSource, record usageRecord) UsageRow {
	row := UsageRow{
		Table:        source.table,
		ID:           record.ID,
		Timestamp:    record.Timestamp,
		Processing:   record.Status == processingStatus,
		BudgetIDs:    distinctIDs(record.BudgetIDs),
		RateLimitIDs: distinctIDs(record.RateLimitIDs),
	}
	if row.Processing {
		return row
	}
	row.Cost = record.Cost
	if source.hasTokens && record.SkipTokens == 0 {
		row.Tokens = record.TotalTokens
	}
	if record.IsRequest == 1 && record.SkipRequests == 0 {
		row.Requests = 1
	}
	return row
}

// distinctIDs parses a JSON list of ids and drops repeats, so a row naming one counter twice counts once.
func distinctIDs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "[]" {
		return nil
	}
	var ids []string
	if err := sonic.UnmarshalString(raw, &ids); err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	out := ids[:0]
	for _, id := range ids {
		if _, dup := seen[id]; dup || id == "" {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
