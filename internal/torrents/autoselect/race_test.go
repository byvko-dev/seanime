package autoselect

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A candidate whose swarm never answers must not hold up the next one for
// the whole metadata timeout: the next starts after the hedge and wins, the
// first is cancelled, and the third never starts.
func TestRaceHedgesPastAStalledCandidate(t *testing.T) {
	var mu sync.Mutex
	var started []int
	var stalledCancelled bool
	begin := time.Now()
	got := race(context.Background(), 3, 50*time.Millisecond, func(ctx context.Context, i int) (*int, error) {
		mu.Lock()
		started = append(started, i)
		mu.Unlock()
		if i == 0 {
			<-ctx.Done()
			mu.Lock()
			stalledCancelled = true
			mu.Unlock()
			return nil, ctx.Err()
		}
		return &i, nil
	}, func(_, _ *int) { t.Error("no late success expected") })

	require.NotNil(t, got)
	require.Equal(t, 1, *got)
	require.Less(t, time.Since(begin), time.Second)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return stalledCancelled
	}, time.Second, 10*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{0, 1}, started)
}

// A candidate that fails starts the next at once, without waiting for the
// hedge.
func TestRaceMovesOnFromAFailureAtOnce(t *testing.T) {
	begin := time.Now()
	got := race(context.Background(), 2, time.Hour, func(ctx context.Context, i int) (*int, error) {
		if i == 0 {
			return nil, errors.New("no metadata")
		}
		return &i, nil
	}, func(_, _ *int) { t.Error("no late success expected") })
	require.NotNil(t, got)
	require.Equal(t, 1, *got)
	require.Less(t, time.Since(begin), time.Second)
}

// A check that succeeds after another won, ignoring its cancellation, is
// handed back so its torrent can be removed.
func TestRaceReportsLateWinners(t *testing.T) {
	release := make(chan struct{})
	late := make(chan int, 1)
	got := race(context.Background(), 2, 10*time.Millisecond, func(ctx context.Context, i int) (*int, error) {
		if i == 0 {
			<-release
		}
		return &i, nil
	}, func(_, v *int) { late <- *v })
	require.NotNil(t, got)
	require.Equal(t, 1, *got)
	close(release)
	select {
	case v := <-late:
		require.Equal(t, 0, v)
	case <-time.After(time.Second):
		t.Fatal("the late success was not reported")
	}
}

// Every candidate failing ends the race with nothing.
func TestRaceAllFail(t *testing.T) {
	got := race(context.Background(), 3, time.Hour, func(ctx context.Context, i int) (*int, error) {
		return nil, errors.New("dead swarm")
	}, func(_, _ *int) {})
	require.Nil(t, got)
}
