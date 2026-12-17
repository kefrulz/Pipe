package logstore

// Metadata keys that mark a log row whose request or tokens governance did not charge. The usage rules
// leave a marked row out of the count it is marked for.
const (
	// MetadataSkipRequests marks a settlement row of a job whose create already counted as a request.
	MetadataSkipRequests = "governance_skip_requests"
	// MetadataSkipTokens marks a read of a stored run that repeats the usage its settlement charged once.
	// It is a key in the metadata JSON, not a column, and the object column cannot replace it: governance
	// skips tokens only for a read whose response carries a provider job, while a plain retrieve of an
	// ordinary response has the same object and is charged.
	MetadataSkipTokens = "governance_skip_tokens"
)

// usageSource is one log table that carries budget and rate-limit attribution. Add any new such table
// here. agent_logs is left out because A2A calls are not billed, and jobs settle through rows in logs.
// A row counts as a request when requestColumn holds requestValue; cost is summed over every row.
type usageSource struct {
	table         string
	hasTokens     bool
	requestColumn string
	requestValue  string
	markers       bool
}

var usageSources = []usageSource{
	// Inference. Tokens and cost are charged for billed failures too; a request only on success.
	{table: "logs", hasTokens: true, requestColumn: "status", requestValue: "success", markers: true},
	// Tool calls. A failed call is charged nothing (no usage, so the tracker skips it), and only
	// a success carries a cost on its row.
	{table: "mcp_tool_logs", requestColumn: "status", requestValue: "success"},
	// Relay calls. Governance counts every relay reply as a request, whatever its status, and
	// only a reply gets budget and rate limit ids on its row, so status is not a filter. A job
	// row (kind job) is a later settlement that adds cost only, so it is not a request. Relays
	// charge no tokens.
	{table: "relay_logs", requestColumn: "kind", requestValue: "call"},
}
