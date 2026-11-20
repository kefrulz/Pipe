package routing

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/plugins/routing/complexity"
	"github.com/maximhq/bifrost/plugins/routing/complexity/suggestrun"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const impactRouterID = "decision-router"

// impactPlugin serves a decision-model router with suggestions, whose logs
// hold six requests from an hour ago (three about refunds) and one from last
// week, each read back as "request <id>". Its decision model is not wired.
func impactPlugin(t *testing.T) *RoutingPlugin {
	t.Helper()
	p, store, _ := suggestionPlugin(t)
	p.SetComplexitySuggestionStore(store, func(_ context.Context, ids []string, _ int) (map[string]string, error) {
		// One read takes at most ComplexitySuggestionTextsPerRead logs, as the
		// server's does.
		ids = ids[:min(len(ids), ComplexitySuggestionTextsPerRead)]
		out := map[string]string{}
		for _, id := range ids {
			if id != "hidden-0" {
				out[id] = "request " + id
			}
		}
		return out, nil
	})
	p.SetEmbeddingRequestExecutor((&decisionEmbeddings{}).execute)
	settings := suggestionTestSettings()
	settings.Embedding = &configstore.ComplexitySuggestionsEmbedding{Provider: "openai", Model: "test-embedding-model"}
	serveDecisionRouter(t, p, impactRouterID, settings, &complexity.DecisionConfig{Provider: "typesafe", Model: "jev-latest"})
	now := time.Now().UTC().Truncate(time.Second)
	for _, id := range []string{"refund-0", "refund-1", "refund-2", "plan-0", "plan-1", "plan-2"} {
		addDecisionLog(t, store, id, impactRouterID, now.Add(-time.Hour), complexity.TierComplex, complexity.MechanismDecision)
	}
	addDecisionLog(t, store, "last-week", impactRouterID, now.Add(-8*24*time.Hour), complexity.TierComplex, complexity.MechanismDecision)
	return p
}

// refundDecisions answers SIMPLE for a request about a refund once the draft
// example describes refunds, and COMPLEX otherwise, counting its calls.
func refundDecisions(calls *atomic.Int64) DecisionRequestExecutor {
	return func(_ *schemas.BifrostContext, req *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		calls.Add(1)
		simple := req.Questions[0].Choices[0].Description.Structured.(map[string]interface{})
		text := *req.Input.Messages[0].Content.Text
		if strings.Contains(text, "refund") && slices.Contains(simple["examples"].([]string), "Check the status of a refund") {
			return decisionChoiceResponse(complexity.TierSimple), nil
		}
		return decisionChoiceResponse(complexity.TierComplex), nil
	}
}

var refundDraft = []complexity.SuggestionPhrase{{Tier: complexity.TierSimple, Text: "Check the status of a refund"}}

// A check asks the router's decision model about a sample of its window,
// with its guidance as it is and with the whole draft added, and reports the
// window's tier mix on each side and the requests that change. The staged
// suggestions' requests are asked about apart from the sample, so they do
// not weight the mix toward the groups the draft was written from.
func TestComplexityImpactCheckAsksAboutTheWindowWithAndWithoutTheDraft(t *testing.T) {
	p := impactPlugin(t)
	ctx := context.Background()
	_, _, err := p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 0, refundDraft, nil, nil, nil)
	require.ErrorIs(t, err, ErrDecisionRequestExecutorNotConfigured)

	var calls atomic.Int64
	var mu sync.Mutex
	var sent []*schemas.BifrostDecisionRequest
	refunds := refundDecisions(&calls)
	p.SetDecisionRequestExecutor(func(ctx *schemas.BifrostContext, req *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		mu.Lock()
		sent = append(sent, req)
		mu.Unlock()
		return refunds(ctx, req)
	})
	var stages []string
	var lastAsked, lastToAsk int
	got, window, err := p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 0, refundDraft, nil, []string{"staged-refund"},
		func(stage string, _, toAsk, asked int, _ float64) {
			mu.Lock()
			defer mu.Unlock()
			if len(stages) == 0 || stages[len(stages)-1] != stage {
				stages = append(stages, stage)
			}
			lastAsked, lastToAsk = asked, toAsk
		})
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, window)
	assert.Equal(t, []string{ImpactCheckStageReading, ImpactCheckStageAsking}, stages)
	assert.Equal(t, 6, lastToAsk, "progress counts the sample: the six requests of the window, not the staged one")
	assert.Equal(t, 6, lastAsked)
	assert.Equal(t, 6, got.Requests, "the window's requests, not last week's")
	assert.Equal(t, 6, got.Total)
	assert.Equal(t, map[string]int{complexity.TierComplex: 6}, got.Live)
	assert.Equal(t, map[string]int{complexity.TierSimple: 3, complexity.TierComplex: 3}, got.Draft)
	require.Len(t, got.Changed, 3)
	for _, c := range got.Changed {
		assert.Contains(t, c.LogID, "refund-")
		assert.Equal(t, complexity.TierComplex, c.From)
		assert.Equal(t, complexity.TierSimple, c.To)
	}
	require.Len(t, got.Focus, 1, "the staged suggestion's request is reported apart from the sample")
	assert.Equal(t, suggestrun.TestedRequest{LogID: "staged-refund", Text: "request staged-refund", Current: suggestrun.DecisionRouting{Tier: complexity.TierComplex},
		With: suggestrun.DecisionRouting{Tier: complexity.TierSimple}, Changed: true}, got.Focus[0])
	assert.EqualValues(t, 14, calls.Load(), "two calls for each of the six sampled requests and the staged one")
	for _, req := range sent {
		assert.Equal(t, schemas.ModelProvider("typesafe"), req.Provider, "the router's own decision model")
		assert.Equal(t, "jev-latest", req.Model)
		assert.Equal(t, routerDecisionRequest(req.Provider, req.Model, nil, nil).Questions[0].Instructions, req.Questions[0].Instructions, "asked as routing asks")
		assert.Equal(t, []string{complexity.TierSimple, complexity.TierMedium, complexity.TierComplex}, choiceTiers(req.Questions[0]))
	}

	// A sample smaller than the window asks about that many and scales to
	// the window; a staged request the sample also drew is asked about once,
	// and one whose text is hidden not at all.
	calls.Store(0)
	got, _, err = p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 2, refundDraft, nil, []string{"refund-0", "hidden-0"}, nil)
	require.NoError(t, err)
	assert.Equal(t, 2, got.Requests)
	assert.Equal(t, 6, got.Total)
	if slices.ContainsFunc(got.Changed, func(c suggestrun.ImpactChange) bool { return c.LogID == "refund-0" }) {
		assert.EqualValues(t, 4, calls.Load(), "the staged request was in the sample")
	} else {
		assert.EqualValues(t, 6, calls.Load())
	}
	require.Len(t, got.Focus, 1, "the hidden request is left out")
	assert.Equal(t, "refund-0", got.Focus[0].LogID)
	assert.True(t, got.Focus[0].Changed)
}

// A check is refused, before anything is asked, for what it cannot check.
func TestComplexityImpactCheckRefusesWhatItCannotCheck(t *testing.T) {
	p := impactPlugin(t)
	var calls atomic.Int64
	p.SetDecisionRequestExecutor(refundDecisions(&calls))
	ctx := context.Background()
	// A router with suggestion settings but no embedding model to read the
	// window with, refused as a suggestion run refuses it.
	noEmbedding := suggestionTestSettings()
	noEmbedding.Enabled = false
	serveDecisionRouter(t, p, "no-embedding", noEmbedding, &complexity.DecisionConfig{Provider: "typesafe", Model: "jev-latest"})
	for name, tc := range map[string]struct {
		router      string
		window      time.Duration
		maxRequests int
		examples    []complexity.SuggestionPhrase
		signals     []complexity.SuggestionPhrase
		want        error
	}{
		"an empty draft":             {impactRouterID, 0, 0, nil, nil, suggestrun.ErrInvalidPhraseTest},
		"another tier's signal":      {impactRouterID, 0, 0, nil, []complexity.SuggestionPhrase{{Tier: complexity.TierSimple, Text: configstore.DefaultComplexityDecisionGuidance().Criteria[complexity.TierComplex].Signals[0]}}, suggestrun.ErrInvalidPhraseTest},
		"another tier's example":     {impactRouterID, 0, 0, []complexity.SuggestionPhrase{{Tier: complexity.TierSimple, Text: configstore.DefaultComplexityDecisionGuidance().Criteria[complexity.TierComplex].Examples[0]}}, nil, suggestrun.ErrInvalidPhraseTest},
		"past the lookback":          {impactRouterID, 30 * 24 * time.Hour, 0, refundDraft, nil, ErrComplexitySuggestionWindow},
		"a sample out of range":      {impactRouterID, 0, suggestrun.MaxImpactRequests + 1, refundDraft, nil, ErrImpactCheckSize},
		"a negative sample":          {impactRouterID, 0, -1, refundDraft, nil, ErrImpactCheckSize},
		"a semantic router":          {captureRouterID, 0, 0, refundDraft, nil, ErrComplexitySuggestionsClassifier},
		"a router it does not serve": {"missing", 0, 0, refundDraft, nil, ErrUnknownComplexityRouter},
		"no embedding model":         {"no-embedding", 0, 0, refundDraft, nil, complexity.ErrNoDecisionEmbedding},
	} {
		_, _, err := p.ComplexitySuggestionExamplesImpact(ctx, tc.router, tc.window, tc.maxRequests, tc.examples, tc.signals, nil, nil)
		require.ErrorIs(t, err, tc.want, name)
		_, err = p.StartComplexityImpactCheck(ctx, ComplexityImpactCheckMeta{RouterID: tc.router, WindowSeconds: int64(tc.window / time.Second), MaxRequests: tc.maxRequests, Examples: tc.examples, Signals: tc.signals})
		require.ErrorIs(t, err, tc.want, name+", when started")
	}
	assert.Zero(t, calls.Load())
}

// impactJobs is a job table for checks: it keeps what is queued and answers
// reads of it.
type impactJobs struct {
	mu        sync.Mutex
	jobs      map[string]*tables.TableSidekiqJob
	cancelled []string
}

func (j *impactJobs) EnqueuePartitioned(_ context.Context, id, kind, partition, metadata, _ string) error {
	if kind != ComplexityImpactCheckJobKind || partition != ComplexityImpactCheckJobKind+":"+impactRouterID {
		return fmt.Errorf("unexpected kind %s / partition %s", kind, partition)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.jobs == nil {
		j.jobs = map[string]*tables.TableSidekiqJob{}
	}
	j.jobs[id] = &tables.TableSidekiqJob{ID: id, Kind: kind, Status: "pending", Metadata: metadata, CreatedAt: time.Now()}
	return nil
}

func (j *impactJobs) Cancel(_ context.Context, id string) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.cancelled = append(j.cancelled, id)
	if job, ok := j.jobs[id]; ok {
		job.Status = "cancelled"
	}
	return true, nil
}

func (j *impactJobs) GetSidekiqJob(_ context.Context, id string) (*tables.TableSidekiqJob, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if job, ok := j.jobs[id]; ok {
		copied := *job
		return &copied, nil
	}
	return nil, nil
}

func (j *impactJobs) GetInFlightSidekiqJobByKind(context.Context, string) (*tables.TableSidekiqJob, error) {
	return nil, nil
}

func (j *impactJobs) GetLatestSidekiqJobByKind(context.Context, string) (*tables.TableSidekiqJob, error) {
	return nil, nil
}

// A check is queued as a job of its router's partition, runs from its job,
// writing its stages and counts to the job's metadata as it goes, and is
// read and cancelled through its router only. Its requests are named by log
// ID; their text never goes into the job.
func TestComplexityImpactCheckRunsAsAJob(t *testing.T) {
	p := impactPlugin(t)
	var calls atomic.Int64
	p.SetDecisionRequestExecutor(refundDecisions(&calls))
	ctx := context.Background()
	meta := ComplexityImpactCheckMeta{RouterID: impactRouterID, WindowSeconds: 86400, MaxRequests: 0, Examples: refundDraft, FocusLogIDs: []string{"staged-refund"}, DraftKey: "draft-1",
		Stage: "stale", Asked: 9}

	_, err := p.StartComplexityImpactCheck(ctx, meta)
	require.ErrorIs(t, err, ErrImpactCheckJobsUnavailable, "with no job runner there is nowhere to run it")
	_, err = p.StartComplexityImpactCheck(ctx, ComplexityImpactCheckMeta{RouterID: impactRouterID, Examples: refundDraft, DraftKey: strings.Repeat("é", maxImpactCheckDraftKey)})
	require.ErrorIs(t, err, ErrImpactCheckJobsUnavailable, "a key of %d characters is within its bound, however many bytes they take", maxImpactCheckDraftKey)
	jobs := &impactJobs{}
	p.SetComplexitySuggestionJobs(jobs, jobs)
	_, err = p.StartComplexityImpactCheck(ctx, ComplexityImpactCheckMeta{RouterID: impactRouterID, Examples: refundDraft, DraftKey: strings.Repeat("k", maxImpactCheckDraftKey+1)})
	require.ErrorIs(t, err, suggestrun.ErrInvalidPhraseTest, "a draft key past its bound")

	id, err := p.StartComplexityImpactCheck(ctx, meta)
	require.NoError(t, err)
	queued, err := p.ComplexityImpactCheck(ctx, impactRouterID, id)
	require.NoError(t, err)
	assert.Equal(t, "pending", queued.Status)
	assert.Equal(t, "draft-1", queued.Meta.DraftKey)
	assert.Empty(t, queued.Meta.Stage, "progress a caller sends is not taken")
	assert.Zero(t, queued.Meta.Asked)
	_, err = p.ComplexityImpactCheck(ctx, captureRouterID, id)
	require.ErrorIs(t, err, ErrImpactCheckNotFound, "another router's check")
	_, err = p.ComplexityImpactCheck(ctx, impactRouterID, "missing")
	require.ErrorIs(t, err, ErrImpactCheckNotFound)

	job, err := jobs.GetSidekiqJob(ctx, id)
	require.NoError(t, err)
	assert.NotContains(t, job.Metadata, "request staged-refund", "request text is not stored with the job")
	var written []ComplexityImpactCheckMeta
	impact, window, final, err := p.RunComplexityImpactCheckJob(ctx, *job, func(metadata string) error {
		var m ComplexityImpactCheckMeta
		require.NoError(t, sonic.UnmarshalString(metadata, &m))
		written = append(written, m)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, window)
	assert.Equal(t, 3, len(impact.Changed))
	require.NotEmpty(t, written)
	assert.Equal(t, ImpactCheckStageReading, written[0].Stage, "each stage is written as it starts")
	assert.Equal(t, ImpactCheckStagePricing, written[len(written)-1].Stage)
	assert.Equal(t, ImpactCheckStagePricing, final.Stage)
	assert.Equal(t, 6, final.ToAsk, "the sample, not the staged request it did not draw")
	assert.Equal(t, 6, final.Asked)
	assert.Equal(t, 6, final.Total)
	assert.Empty(t, final.Error)

	// A failed check ends with its error in its metadata.
	p.SetDecisionRequestExecutor(func(*schemas.BifrostContext, *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "decision model down"}}
	})
	_, _, failed, err := p.RunComplexityImpactCheckJob(ctx, *job, nil)
	require.ErrorContains(t, err, "decision model down")
	assert.Contains(t, failed.Error, "decision model down")

	cancelled, err := p.CancelComplexityImpactCheck(ctx, impactRouterID, id)
	require.NoError(t, err)
	assert.Equal(t, "cancelled", cancelled.Status)
	assert.Equal(t, []string{id}, jobs.cancelled)
	_, err = p.CancelComplexityImpactCheck(ctx, captureRouterID, id)
	require.ErrorIs(t, err, ErrImpactCheckNotFound, "another router's check is not cancelled")
	assert.Len(t, jobs.cancelled, 1)
}

// A sample larger than one text read is read in several: every request it
// draws is asked about, and the window's total is not cut to what one read
// returns.
func TestComplexityImpactCheckReadsASampleLargerThanOneTextRead(t *testing.T) {
	p, store, _ := suggestionPlugin(t)
	p.SetComplexitySuggestionStore(store, func(_ context.Context, ids []string, _ int) (map[string]string, error) {
		ids = ids[:min(len(ids), ComplexitySuggestionTextsPerRead)]
		out := make(map[string]string, len(ids))
		for _, id := range ids {
			out[id] = "request " + id
		}
		return out, nil
	})
	p.SetEmbeddingRequestExecutor((&decisionEmbeddings{}).execute)
	settings := suggestionTestSettings()
	settings.Embedding = &configstore.ComplexitySuggestionsEmbedding{Provider: "openai", Model: "test-embedding-model"}
	serveDecisionRouter(t, p, impactRouterID, settings, &complexity.DecisionConfig{Provider: "typesafe", Model: "jev-latest"})
	now := time.Now().UTC().Truncate(time.Second)
	const logs = 3*ComplexitySuggestionTextsPerRead + 5
	for i := range logs {
		addDecisionLog(t, store, fmt.Sprintf("log-%d", i), impactRouterID, now.Add(-time.Hour), complexity.TierComplex, complexity.MechanismDecision)
	}
	var calls atomic.Int64
	p.SetDecisionRequestExecutor(refundDecisions(&calls))

	got, _, err := p.ComplexitySuggestionExamplesImpact(context.Background(), impactRouterID, 24*time.Hour, 0, refundDraft, nil, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, logs, got.Requests, "the whole window is asked about")
	assert.Equal(t, logs, got.Total)
	assert.Equal(t, int64(2*logs), calls.Load(), "two calls per request")

	calls.Store(0)
	got, _, err = p.ComplexitySuggestionExamplesImpact(context.Background(), impactRouterID, 24*time.Hour, ComplexitySuggestionTextsPerRead+10, refundDraft, nil, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, ComplexitySuggestionTextsPerRead+10, got.Requests, "a sample past one read is asked about whole")
	assert.Equal(t, logs, got.Total)
}

// A decision call that fails is tried again; a request still unanswered is
// left out of the sample, as one whose text is gone is, and counted, so one
// slow call does not fail the check. A check none of whose requests is
// answered fails.
func TestComplexityImpactCheckLeavesOutARequestTheDecisionModelDoesNotAnswer(t *testing.T) {
	p := impactPlugin(t)
	ctx := context.Background()
	var calls atomic.Int64
	refunds := refundDecisions(&calls)
	var mu sync.Mutex
	failed := map[string]int{}
	p.SetDecisionRequestExecutor(func(bctx *schemas.BifrostContext, req *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		text := *req.Input.Messages[0].Content.Text
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.Contains(text, "plan-0"):
			// Never answered.
			failed[text]++
			return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "request timed out waiting for provider response: context deadline exceeded"}}
		case strings.Contains(text, "plan-1") && failed[text] == 0:
			// Answered when tried again.
			failed[text]++
			return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "request timed out waiting for provider response: context deadline exceeded"}}
		}
		return refunds(bctx, req)
	})
	var lastToAsk, lastAsked int
	got, _, err := p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 0, refundDraft, nil, nil,
		func(_ string, _, toAsk, asked int, _ float64) {
			mu.Lock()
			defer mu.Unlock()
			lastToAsk, lastAsked = toAsk, asked
		})
	require.NoError(t, err)
	assert.Equal(t, 1, got.Unanswered, "plan-0 is never answered")
	assert.Equal(t, 5, got.Requests, "the five answered requests make the sample")
	assert.Equal(t, 5, got.Total, "and the window is scaled by what was answered")
	assert.Equal(t, map[string]int{complexity.TierSimple: 3, complexity.TierComplex: 2}, got.Draft)
	assert.Equal(t, 6, lastToAsk)
	assert.Equal(t, 6, lastAsked, "an unanswered request is still counted as asked")
	assert.Equal(t, 2, failed["request plan-0"], "tried twice, then left out")
	assert.Equal(t, 1, failed["request plan-1"], "answered when tried again")

	p.SetDecisionRequestExecutor(func(*schemas.BifrostContext, *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "provider is down"}}
	})
	_, _, err = p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 0, refundDraft, nil, nil, nil)
	require.Error(t, err, "no request answered")
	assert.Contains(t, err.Error(), "provider is down")
}

// A draft of signals alone is checked the way examples are: the decision
// model reads them beside the tier's own signals, and the requests they
// describe move to their tier. A check started with them keeps them.
func TestComplexityImpactCheckChecksSignals(t *testing.T) {
	p := impactPlugin(t)
	ctx := context.Background()
	signal := []complexity.SuggestionPhrase{{Tier: complexity.TierSimple, Text: "Recall one documented procedure"}}
	p.SetDecisionRequestExecutor(func(_ *schemas.BifrostContext, req *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
		simple := req.Questions[0].Choices[0].Description.Structured.(map[string]interface{})
		text := *req.Input.Messages[0].Content.Text
		if signals, _ := simple["signals"].([]string); strings.Contains(text, "plan-") && slices.Contains(signals, signal[0].Text) {
			return decisionChoiceResponse(complexity.TierSimple), nil
		}
		return decisionChoiceResponse(complexity.TierComplex), nil
	})
	got, _, err := p.ComplexitySuggestionExamplesImpact(ctx, impactRouterID, 24*time.Hour, 0, nil, signal, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{complexity.TierSimple: 3, complexity.TierComplex: 3}, got.Draft)
	require.Len(t, got.Changed, 3)
	for _, c := range got.Changed {
		assert.Contains(t, c.LogID, "plan-")
	}

	jobs := &impactJobs{}
	p.SetComplexitySuggestionJobs(jobs, jobs)
	id, err := p.StartComplexityImpactCheck(ctx, ComplexityImpactCheckMeta{RouterID: impactRouterID, Signals: signal})
	require.NoError(t, err)
	queued, err := p.ComplexityImpactCheck(ctx, impactRouterID, id)
	require.NoError(t, err)
	assert.Equal(t, signal, queued.Meta.Signals)
}
