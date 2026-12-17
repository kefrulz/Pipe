// Package usageticket lets a governance usage sync freeze a small set of counters on a node without
// pausing the gateway.
//
// A request that is about to charge counters takes a Ticket from the node's Book. The ticket names the
// counters and has two parts: the charge (governance finished adding to the counters or decided not to)
// and the log row (logging queued the row that records the charge, or will never write one). The Book keeps
// outstanding tickets in one set. To commit a batch of counters the sync freezes their IDs: requests that
// touch a frozen ID wait before they take a ticket, and the freeze returns once every ticket that already
// touches the batch has both parts released. From then on the counters and the logs agree for the batch,
// and no new charge can start until the thaw.
//
// A ticket that is never released only makes a drain time out. It cannot corrupt a counter.
package usageticket

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// DefaultMaxWaiters is the number of waiting requests after which a freeze reports an overflow.
const DefaultMaxWaiters = 2000

// leakAfter is how long a ticket may be held before a freeze treats it as leaked and forgets it. A request
// holds its ticket from its charge to its queued row, which is milliseconds, so a ticket this old was
// never released, and waiting on it would only stall every later batch.
const leakAfter = 10 * time.Minute

// drainPoll is how often a drain re-checks its tickets. The tickets are in flight for milliseconds, so a
// short poll is cheaper than a channel allocated for every request.
const drainPoll = 2 * time.Millisecond

// enabledBooks counts the books that are enabled in this process, normally one while a node takes part in a
// sync and none otherwise. ClaimOf reads it so a request on a node outside a sync does no context lookup.
var enabledBooks atomic.Int32

// Part bits of a ticket that are still outstanding.
const (
	partCharge int32 = 1 << iota
	partLog
)

// Ticket is one request's claim on its counters, held from just before it charges them until its log row
// is queued. All methods are safe on a nil ticket and safe to call more than once.
type Ticket struct {
	book    *Book
	ids     []string
	pending atomic.Int32
	started time.Time
}

// Charged releases the charge part: governance has added the usage to the counters, or has decided it will not.
func (t *Ticket) Charged() { t.release(partCharge) }

// Logged releases the log part: the row that records the charge is in the writer queue, or will never be written.
func (t *Ticket) Logged() { t.release(partLog) }

// release clears one part, and takes the ticket out of the book when both parts are gone.
func (t *Ticket) release(part int32) {
	if t == nil {
		return
	}
	for {
		old := t.pending.Load()
		if old&part == 0 {
			return
		}
		if t.pending.CompareAndSwap(old, old&^part) {
			if old&^part == 0 {
				t.book.remove(t)
			}
			return
		}
	}
}

// Extend adds counters the request only learns about while it charges, such as the model-scoped limits of a
// job settlement. It waits while any of them is frozen, so the ticket never touches a counter that is being
// committed. It does nothing on a nil ticket.
func (t *Ticket) Extend(ids []string) {
	if t == nil || len(ids) == 0 {
		return
	}
	t.book.extend(t, ids)
}

// Stats is what a freeze saw from its start to its thaw.
type Stats struct {
	// Waited is how many requests waited for the thaw, and PeakWaiters the most that waited at once.
	Waited      int
	PeakWaiters int
	// Overflowed says PeakWaiters went past the cap the freeze was given.
	Overflowed bool
}

// Book is a node's set of outstanding tickets and its freeze gate. The zero value is not usable; use NewBook.
type Book struct {
	enabled atomic.Bool

	mu      sync.Mutex
	tickets map[*Ticket]struct{}

	// frozen is the ID set of the batch being committed, nil when idle. thawed is closed when it ends.
	frozen     map[string]struct{}
	thawed     chan struct{}
	lease      *time.Timer
	maxWaiters int
	waiters    int
	stats      Stats
	// draining are the tickets that touched the frozen IDs when the freeze began.
	draining []*Ticket
}

// NewBook returns a disabled book. While disabled, Enter returns no ticket and costs one atomic load.
func NewBook() *Book {
	return &Book{tickets: make(map[*Ticket]struct{})}
}

// Enable turns ticket accounting on. A node enables its book when it joins a usage sync run and disables it
// when it leaves, so a node outside a sync pays nothing per request. A request that took no ticket before
// Enable, because its charge or its parked log row was already under way, is not tracked, and a freeze cannot
// wait for it. The caller leaves a grace period between Enable and the first freeze that covers them. A ticket
// has a charge part and a log part, so a charge that writes no log row must release the log part itself with
// Logged.
func (b *Book) Enable() {
	if !b.enabled.Swap(true) {
		enabledBooks.Add(1)
	}
}

// Disable stops taking tickets. While a freeze is in place the tickets already taken stay in the book until
// they are released, so the freeze keeps draining them. With no freeze they are forgotten: once no book is
// enabled ClaimOf answers nil, so a request still in flight never releases its ticket, and a ticket left in
// the book would stall the drain of the next run.
func (b *Book) Disable() {
	if b.enabled.Swap(false) {
		enabledBooks.Add(-1)
	}
	b.mu.Lock()
	if b.frozen == nil {
		clear(b.tickets)
	}
	b.mu.Unlock()
}

// Enabled reports whether tickets are being taken.
func (b *Book) Enabled() bool { return b != nil && b.enabled.Load() }

// Enter takes a ticket for the budgets and rate limits a request charges. While any of them is frozen it
// waits for the thaw, which the lease bounds. It returns nil when the book is disabled or there are no
// counters, so callers hold the result without checking. The two slices are joined only when the book is
// enabled, so a node that never syncs allocates nothing here. The wait is not cancellable on purpose: the
// caller is a post-hook that must go on to charge.
func (b *Book) Enter(budgetIDs, rateLimitIDs []string) *Ticket {
	if !b.Enabled() || len(budgetIDs)+len(rateLimitIDs) == 0 {
		return nil
	}
	ids := append(append(make([]string, 0, len(budgetIDs)+len(rateLimitIDs)), budgetIDs...), rateLimitIDs...)
	t := &Ticket{book: b, ids: ids, started: time.Now()}
	t.pending.Store(partCharge | partLog)
	b.waitUntilClear(ids, func() { b.tickets[t] = struct{}{} })
	return t
}

// extend adds ids to t once none of them is frozen.
func (b *Book) extend(t *Ticket, ids []string) {
	b.waitUntilClear(ids, func() { t.ids = append(t.ids, ids...) })
}

// waitUntilClear runs register under the lock at a moment when none of ids is frozen. Checking and
// registering under one lock is what makes the freeze exact: a request is either registered before the
// freeze, and the freeze drains it, or it sees the freeze and waits.
func (b *Book) waitUntilClear(ids []string, register func()) {
	var waited bool
	for {
		b.mu.Lock()
		if !b.touchesFrozen(ids) {
			register()
			if waited {
				b.waiters--
			}
			b.mu.Unlock()
			return
		}
		if !waited {
			waited = true
			b.waiters++
			b.stats.Waited++
			if b.waiters > b.stats.PeakWaiters {
				b.stats.PeakWaiters = b.waiters
			}
			if b.maxWaiters > 0 && b.waiters > b.maxWaiters {
				b.stats.Overflowed = true
			}
		}
		thawed := b.thawed
		b.mu.Unlock()
		<-thawed
	}
}

// touchesFrozen reports whether any of ids is frozen. The caller holds mu.
func (b *Book) touchesFrozen(ids []string) bool {
	if b.frozen == nil {
		return false
	}
	for _, id := range ids {
		if _, ok := b.frozen[id]; ok {
			return true
		}
	}
	return false
}

// remove takes a fully released ticket out of the set.
func (b *Book) remove(t *Ticket) {
	b.mu.Lock()
	delete(b.tickets, t)
	b.mu.Unlock()
}

// Outstanding is how many tickets are held.
func (b *Book) Outstanding() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.tickets)
}

// Freeze makes requests that touch ids wait, and notes the tickets that already do. Call WaitDrained next.
// The freeze thaws on its own when lease passes without a Renew, so a coordinator that dies leaves nothing
// frozen. maxWaiters is the number of waiting requests after which Stats reports an overflow; zero uses the default.
// It fails when a freeze is already in place: one batch is committed at a time.
func (b *Book) Freeze(ids []string, lease time.Duration, maxWaiters int) error {
	if len(ids) == 0 {
		return fmt.Errorf("a freeze needs at least one counter")
	}
	if maxWaiters <= 0 {
		maxWaiters = DefaultMaxWaiters
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.frozen != nil {
		return fmt.Errorf("a batch is already frozen on this node")
	}
	b.frozen = make(map[string]struct{}, len(ids))
	for _, id := range ids {
		b.frozen[id] = struct{}{}
	}
	b.thawed = make(chan struct{})
	b.maxWaiters = maxWaiters
	b.stats = Stats{}
	b.draining = b.draining[:0]
	for t := range b.tickets {
		if time.Since(t.started) > leakAfter {
			delete(b.tickets, t)
			continue
		}
		if t.touches(b.frozen) {
			b.draining = append(b.draining, t)
		}
	}
	b.lease = time.AfterFunc(lease, func() { b.Thaw() })
	return nil
}

// touches reports whether any counter of the ticket is in set. The caller holds the book's lock, which
// also guards ids against Extend.
func (t *Ticket) touches(set map[string]struct{}) bool {
	for _, id := range t.ids {
		if _, ok := set[id]; ok {
			return true
		}
	}
	return false
}

// Renew pushes the thaw of the current freeze lease from now. It does nothing when idle.
func (b *Book) Renew(lease time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.frozen != nil && b.lease != nil {
		b.lease.Reset(lease)
	}
}

// WaitDrained returns once every ticket that touched the frozen counters when the freeze began has both parts
// released, or ctx ends. The error names the oldest ticket still held, which is how a leak shows.
func (b *Book) WaitDrained(ctx context.Context) error {
	b.mu.Lock()
	draining := append([]*Ticket(nil), b.draining...)
	b.mu.Unlock()
	for {
		var oldest *Ticket
		for _, t := range draining {
			if t.pending.Load() != 0 && (oldest == nil || t.started.Before(oldest.started)) {
				oldest = t
			}
		}
		if oldest == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("a request has held its ticket for %s (%w)", time.Since(oldest.started).Round(time.Millisecond), context.Cause(ctx))
		case <-time.After(drainPoll):
		}
	}
}

// Overflowed reports whether more requests wait on the freeze than it allows.
func (b *Book) Overflowed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stats.Overflowed
}

// Frozen reports whether a freeze is in place.
func (b *Book) Frozen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.frozen != nil
}

// Thaw ends the freeze, wakes every waiting request, and returns what the freeze saw. It does nothing
// when idle, so the coordinator's thaw and the lease's can both run.
func (b *Book) Thaw() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.frozen == nil {
		return Stats{}
	}
	stats := b.stats
	b.frozen, b.draining = nil, b.draining[:0]
	if b.lease != nil {
		b.lease.Stop()
		b.lease = nil
	}
	close(b.thawed)
	return stats
}

// Claim is the tickets one request holds, shared by every plugin that handles the request. A request that
// charges more than once, such as a fallback chain that bills each attempt, still logs one row, and that row
// releases the log part of all the tickets.
//
// The logging plugin's hook calls End when it returns. A row the hook queued has been handed to the
// writer by then, so End releases the log part at once. A row that is parked, waiting for its trace to end
// or for a guardrail verdict, holds the claim with Park, and the log part is released when the row reaches
// the writer queue (Unpark), or when it is dropped.
type Claim struct {
	mu       sync.Mutex
	tickets  []*Ticket
	parked   int
	hookDone bool
}

// Park records that a row holds the claim until Unpark. It is safe on a nil claim.
func (c *Claim) Park() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.parked++
	c.mu.Unlock()
}

// Unpark ends one Park. If the logging hook has already returned and no other row is parked, the log part is released.
func (c *Claim) Unpark() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.parked--
	release := c.hookDone && c.parked <= 0
	if release {
		c.hookDone = false
	}
	tickets := c.tickets
	c.mu.Unlock()
	if release {
		releaseLogged(tickets)
	}
}

// Done says the logging hook for this request has returned. The log part is released now unless a row is
// still parked, in which case the last Unpark releases it. It is safe on a nil claim.
func (c *Claim) Done() {
	if c == nil {
		return
	}
	c.mu.Lock()
	release := c.parked <= 0
	c.hookDone = !release
	tickets := c.tickets
	c.mu.Unlock()
	if release {
		releaseLogged(tickets)
	}
}

// releaseLogged releases the log part of every ticket.
func releaseLogged(tickets []*Ticket) {
	for _, t := range tickets {
		t.Logged()
	}
}

// ctxKey is the context key of a request's claim.
type ctxKey struct{}

// Attach adds the ticket to the request's claim, which a later plugin in the same request takes with
// ClaimOf to release the log part. A nil ticket is ignored.
func Attach(ctx *schemas.BifrostContext, t *Ticket) {
	if t == nil {
		return
	}
	claim, _ := ctx.Value(ctxKey{}).(*Claim)
	if claim == nil {
		claim = &Claim{}
		ctx.SetValue(ctxKey{}, claim)
	}
	claim.mu.Lock()
	claim.tickets = append(claim.tickets, t)
	claim.mu.Unlock()
}

// ClaimOf returns the claim of the request, or nil when it holds none. While no book on the node is enabled
// no request holds a claim, so it answers nil from one load without looking in ctx, which is what keeps a node
// outside a sync at the cost it had before tickets existed.
func ClaimOf(ctx context.Context) *Claim {
	if enabledBooks.Load() == 0 {
		return nil
	}
	claim, _ := ctx.Value(ctxKey{}).(*Claim)
	return claim
}

// End says the logging hook for the request has returned: it calls Done on the request's claim, if any.
func End(ctx context.Context) {
	ClaimOf(ctx).Done()
}

// ticketKey is the context key of the ticket a job settlement holds.
type ticketKey struct{}

// ContextWith returns a plain context carrying the ticket, for work that outlives a request such as a job settlement.
func ContextWith(ctx context.Context, t *Ticket) context.Context {
	return context.WithValue(ctx, ticketKey{}, t)
}

// From returns the ticket ContextWith put in the context, or nil.
func From(ctx context.Context) *Ticket {
	t, _ := ctx.Value(ticketKey{}).(*Ticket)
	return t
}
