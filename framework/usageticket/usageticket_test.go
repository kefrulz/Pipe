package usageticket

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

// enabledBook returns a book that takes tickets with a log part.
func enabledBook() *Book {
	b := NewBook()
	b.Enable()
	return b
}

// TestDisabledBookTakesNoTickets checks that a node that cannot run a usage sync pays nothing per request.
func TestDisabledBookTakesNoTickets(t *testing.T) {
	b := NewBook()
	require.Nil(t, b.Enter([]string{"a"}, nil))
	require.Zero(t, b.Outstanding())
	// A nil ticket and a nil claim are safe to release.
	var ticket *Ticket
	ticket.Charged()
	ticket.Logged()
	ticket.Extend([]string{"a"})
	var claim *Claim
	claim.Park()
	claim.Unpark()
	claim.Done()
}

// TestDisableStopsTakingTicketsAndForgetsTheOnesTaken checks that a book switched off between syncs takes no
// ticket and forgets the ones taken, which no request can release once no book is enabled. A freeze still in
// place keeps them, so it drains them.
func TestDisableStopsTakingTicketsAndForgetsTheOnesTaken(t *testing.T) {
	b := enabledBook()
	held := b.Enter([]string{"a"}, nil)
	require.NotNil(t, held)
	b.Disable()
	require.False(t, b.Enabled())
	require.Nil(t, b.Enter([]string{"a"}, nil))
	require.Zero(t, b.Outstanding())
	held.Charged()
	held.Logged()
	b.Enable()
	require.NotNil(t, b.Enter([]string{"a"}, nil))

	b = enabledBook()
	held = b.Enter([]string{"a"}, nil)
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 0))
	b.Disable()
	require.Equal(t, 1, b.Outstanding(), "a freeze in place keeps draining")
	b.Thaw()
}

// TestTicketNeedsBothPartsReleased checks that a ticket stays outstanding until its charge and its log row
// are both released, in either order, and that releasing a part twice does nothing.
func TestTicketNeedsBothPartsReleased(t *testing.T) {
	b := enabledBook()
	ticket := b.Enter([]string{"a", "b"}, nil)
	require.Equal(t, 1, b.Outstanding())
	ticket.Charged()
	ticket.Charged()
	require.Equal(t, 1, b.Outstanding(), "the log part is still held")
	ticket.Logged()
	ticket.Logged()
	require.Zero(t, b.Outstanding())

	other := b.Enter([]string{"a"}, nil)
	other.Logged()
	require.Equal(t, 1, b.Outstanding())
	other.Charged()
	require.Zero(t, b.Outstanding())
}

// TestFreezeDrainsOnlyTicketsOfTheBatch checks that a freeze waits for the tickets that touch its counters,
// and not for a ticket on other counters, and that a request on other counters is never made to wait.
func TestFreezeDrainsOnlyTicketsOfTheBatch(t *testing.T) {
	b := enabledBook()
	touching := b.Enter([]string{"a", "x"}, nil)
	elsewhere := b.Enter([]string{"y"}, nil)
	require.NoError(t, b.Freeze([]string{"a", "b"}, time.Minute, 0))

	drained := make(chan error, 1)
	go func() { drained <- b.WaitDrained(context.Background()) }()
	select {
	case <-drained:
		t.Fatal("the drain returned while a ticket on the batch was held")
	case <-time.After(30 * time.Millisecond):
	}
	touching.Charged()
	select {
	case <-drained:
		t.Fatal("the drain returned while the log row of a ticket was not queued")
	case <-time.After(30 * time.Millisecond):
	}
	touching.Logged()
	require.NoError(t, <-drained, "the ticket on y was never waited for")

	// A request on counters outside the batch passes at once.
	began := time.Now()
	free := b.Enter([]string{"z"}, nil)
	require.Less(t, time.Since(began), 20*time.Millisecond)
	free.Charged()
	free.Logged()
	elsewhere.Charged()
	elsewhere.Logged()
	require.EqualValues(t, 0, b.Thaw().Waited, "nobody waited")
}

// TestFrozenRequestsWaitUntilThaw checks that requests on a frozen counter wait for the thaw, that they are
// counted, and that they take their ticket afterwards.
func TestFrozenRequestsWaitUntilThaw(t *testing.T) {
	b := enabledBook()
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 0))
	var entered atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticket := b.Enter([]string{"a"}, nil)
			entered.Add(1)
			ticket.Charged()
			ticket.Logged()
		}()
	}
	require.Eventually(t, func() bool { b.mu.Lock(); defer b.mu.Unlock(); return b.waiters == 20 }, time.Second, time.Millisecond)
	require.Zero(t, entered.Load(), "nobody enters while frozen")
	require.True(t, b.Frozen())
	stats := b.Thaw()
	wg.Wait()
	require.EqualValues(t, 20, entered.Load())
	require.Equal(t, 20, stats.Waited)
	require.Equal(t, 20, stats.PeakWaiters)
	require.False(t, stats.Overflowed)
	require.Zero(t, b.Outstanding())
	require.False(t, b.Frozen())
	require.Equal(t, Stats{}, b.Thaw(), "a second thaw does nothing")
}

// TestWaiterCapReportsOverflow checks that more waiters than the cap are reported while they keep waiting.
func TestWaiterCapReportsOverflow(t *testing.T) {
	b := enabledBook()
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 3))
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := b.Enter([]string{"a"}, nil)
			t.Charged()
			t.Logged()
		}()
	}
	// Wait until all five goroutines are blocked inside Enter, not just until the cap is crossed.
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.waiters == 5
	}, 5*time.Second, time.Millisecond)
	stats := b.Thaw()
	wg.Wait()
	require.True(t, stats.Overflowed)
	require.Equal(t, 5, stats.PeakWaiters)
}

// TestLeaseExpiryThaws checks that a freeze nobody renews ends by itself, and that a renewal keeps it.
func TestLeaseExpiryThaws(t *testing.T) {
	b := enabledBook()
	require.NoError(t, b.Freeze([]string{"a"}, 80*time.Millisecond, 0))
	for i := 0; i < 4; i++ {
		time.Sleep(30 * time.Millisecond)
		b.Renew(80 * time.Millisecond)
	}
	require.True(t, b.Frozen(), "renewed, so still frozen after more than one lease")

	done := make(chan struct{})
	go func() {
		b.Enter([]string{"a"}, nil).Charged()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the lease did not expire")
	}
	require.False(t, b.Frozen())
}

// TestOneFreezeAtATime checks that a second freeze is refused while one is in place, and allowed after the thaw.
func TestOneFreezeAtATime(t *testing.T) {
	b := enabledBook()
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 0))
	require.Error(t, b.Freeze([]string{"b"}, time.Minute, 0))
	b.Thaw()
	require.NoError(t, b.Freeze([]string{"b"}, time.Minute, 0))
	b.Thaw()
	require.Error(t, b.Freeze(nil, time.Minute, 0), "an empty batch is not a freeze")
}

// TestWaitDrainedNamesAStuckTicket checks that a drain that times out says a ticket is held, which is how a leak shows.
func TestWaitDrainedNamesAStuckTicket(t *testing.T) {
	b := enabledBook()
	b.Enter([]string{"a"}, nil)
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := b.WaitDrained(ctx)
	require.ErrorContains(t, err, "held its ticket")
	b.Thaw()
}

// TestLeakedTicketsAreForgotten checks that a ticket held far longer than any request is not waited for.
func TestLeakedTicketsAreForgotten(t *testing.T) {
	b := enabledBook()
	leaked := b.Enter([]string{"a"}, nil)
	leaked.started = time.Now().Add(-2 * leakAfter)
	require.NoError(t, b.Freeze([]string{"a"}, time.Minute, 0))
	require.NoError(t, b.WaitDrained(context.Background()))
	require.Zero(t, b.Outstanding())
	b.Thaw()
}

// TestExtendWaitsOnFrozenCounters checks that a ticket that learns of more counters while it charges takes
// them in only when they are not frozen.
func TestExtendWaitsOnFrozenCounters(t *testing.T) {
	b := enabledBook()
	ticket := b.Enter([]string{"a"}, nil)
	require.NoError(t, b.Freeze([]string{"m"}, time.Minute, 0))
	extended := make(chan struct{})
	go func() {
		ticket.Extend([]string{"m"})
		close(extended)
	}()
	select {
	case <-extended:
		t.Fatal("the ticket took a frozen counter")
	case <-time.After(30 * time.Millisecond):
	}
	b.Thaw()
	<-extended
	// The ticket now touches m, so a freeze of m waits for it.
	require.NoError(t, b.Freeze([]string{"m"}, time.Minute, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	require.Error(t, b.WaitDrained(ctx))
	ticket.Charged()
	ticket.Logged()
	require.NoError(t, b.WaitDrained(context.Background()))
	b.Thaw()
}

// TestClaimReleasesLogPartWhenTheHookReturns checks the three ways a row leaves the logging hook: queued
// inside the hook, parked and written after the hook returned, and parked and written before it returned.
func TestClaimReleasesLogPartWhenTheHookReturns(t *testing.T) {
	newRequest := func() (*Book, *schemas.BifrostContext, *Ticket) {
		b := enabledBook()
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		ticket := b.Enter([]string{"a"}, nil)
		Attach(ctx, ticket)
		ticket.Charged()
		return b, ctx, ticket
	}

	b, ctx, _ := newRequest()
	require.Equal(t, 1, b.Outstanding())
	ClaimOf(ctx).Done()
	require.Zero(t, b.Outstanding(), "no row parked: released at once")

	b, ctx, _ = newRequest()
	claim := ClaimOf(ctx)
	claim.Park()
	claim.Done()
	require.Equal(t, 1, b.Outstanding(), "a parked row still holds the request")
	claim.Unpark()
	require.Zero(t, b.Outstanding(), "released when the parked row reached the queue")

	b, ctx, _ = newRequest()
	claim = ClaimOf(ctx)
	claim.Park()
	claim.Unpark()
	require.Equal(t, 1, b.Outstanding(), "the hook has not returned yet")
	claim.Done()
	require.Zero(t, b.Outstanding())

	// Two rows from one request, as a fan-out of list calls writes.
	b, ctx, _ = newRequest()
	claim = ClaimOf(ctx)
	claim.Park()
	claim.Park()
	claim.Done()
	claim.Unpark()
	require.Equal(t, 1, b.Outstanding())
	claim.Unpark()
	require.Zero(t, b.Outstanding())
}

// TestClaimCoversEveryAttemptOfARequest checks that a request that charges twice, such as a fallback, has
// both tickets released by the one row it logs.
func TestClaimCoversEveryAttemptOfARequest(t *testing.T) {
	b := enabledBook()
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	for i := 0; i < 2; i++ {
		ticket := b.Enter([]string{"a"}, nil)
		Attach(ctx, ticket)
		ticket.Charged()
	}
	require.Equal(t, 2, b.Outstanding())
	ClaimOf(ctx).Done()
	require.Zero(t, b.Outstanding())
}

// TestJobSettlementTicketThroughContext checks the plain-context path a job settlement uses.
func TestJobSettlementTicketThroughContext(t *testing.T) {
	b := enabledBook()
	ticket := b.Enter([]string{"a"}, nil)
	ticket.Logged()
	ctx := ContextWith(context.Background(), ticket)
	require.Same(t, ticket, From(ctx))
	require.Nil(t, From(context.Background()))
	ticket.Charged()
	require.Zero(t, b.Outstanding())
}

// TestEnabledBooksFollowEnableAndDisable checks the count ClaimOf reads: a book counts once however often it is
// enabled, and not at all once disabled.
func TestEnabledBooksFollowEnableAndDisable(t *testing.T) {
	base := enabledBooks.Load()
	b := NewBook()
	b.Enable()
	b.Enable()
	require.Equal(t, base+1, enabledBooks.Load())
	b.Disable()
	b.Disable()
	require.Equal(t, base, enabledBooks.Load())
}

// BenchmarkTicketPath measures what one charging request pays the book on top of what 2.9.2 paid, which
// had no book at all. "2.9.2" does nothing. "book off" is a node outside a sync, which is every node but the
// ones in a run: Enter, Attach, the charge release and the logging hook's End, on a context made before the
// loop so only the book's own cost shows. "in a sync" is a node in a run, where every request takes a ticket,
// so its context is made per request, as is "request context only", which is what that variant adds to. Run
// it with -run xxx: a test that enabled a book would make "book off" look claims up.
func BenchmarkTicketPath(b *testing.B) {
	budgetIDs := []string{"budget-vk", "budget-team", "budget-customer", "budget-provider"}
	rateLimitIDs := []string{"rl-vk", "rl-team", "rl-provider"}
	newCtx := func() *schemas.BifrostContext {
		return schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	}
	b.Run("2.9.2", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
			}
		})
	})
	b.Run("book off", func(b *testing.B) {
		book := NewBook()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			ctx := newCtx()
			for pb.Next() {
				ticket := book.Enter(budgetIDs, rateLimitIDs)
				Attach(ctx, ticket)
				ticket.Charged()
				End(ctx)
			}
		})
	})
	b.Run("request context only", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_ = newCtx()
			}
		})
	})
	b.Run("in a sync", func(b *testing.B) {
		book := enabledBook()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ctx := newCtx()
				ticket := book.Enter(budgetIDs, rateLimitIDs)
				Attach(ctx, ticket)
				ticket.Charged()
				End(ctx)
			}
		})
	})
}
