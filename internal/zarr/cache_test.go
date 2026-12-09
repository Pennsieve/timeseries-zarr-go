package zarr

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLRUEvictsTheLeastRecentlyUsedEntry(t *testing.T) {
	c := newLRU[string, int](10)
	c.put("a", 1, 4)
	c.put("b", 2, 4)
	if _, ok := c.get("a"); !ok { // a is now newer than b
		t.Fatal("a missing")
	}
	c.put("c", 3, 4) // 12 bytes: evicts b
	if _, ok := c.get("b"); ok {
		t.Error("b survived, want it evicted")
	}
	for _, key := range []string{"a", "c"} {
		if _, ok := c.get(key); !ok {
			t.Errorf("%s evicted, want it kept", key)
		}
	}
	if c.bytes() != 8 || c.len() != 2 {
		t.Errorf("bytes=%d len=%d, want 8 and 2", c.bytes(), c.len())
	}
}

func TestLRUBoundsBytesNotEntries(t *testing.T) {
	c := newLRU[int, []byte](100)
	for i := range 50 {
		c.put(i, make([]byte, 30), 30)
		if c.bytes() > 100 {
			t.Fatalf("holds %d bytes, budget 100", c.bytes())
		}
	}
	if c.len() != 3 {
		t.Errorf("len = %d, want 3 entries of 30 bytes", c.len())
	}
	if _, ok := c.get(49); !ok {
		t.Error("newest entry missing")
	}
}

func TestLRUReplacesAnEntryAndAdjustsBytes(t *testing.T) {
	c := newLRU[string, int](10)
	c.put("a", 1, 4)
	c.put("a", 2, 7)
	if v, _ := c.get("a"); v != 2 || c.bytes() != 7 || c.len() != 1 {
		t.Errorf("value=%d bytes=%d len=%d, want 2, 7, 1", v, c.bytes(),
			c.len())
	}
	c.put("b", 3, 5) // 12 bytes: evicts a
	if _, ok := c.get("a"); ok || c.bytes() != 5 {
		t.Errorf("a kept or bytes=%d, want a evicted and 5 bytes", c.bytes())
	}
}

func TestLRUSkipsEntriesLargerThanTheBudget(t *testing.T) {
	c := newLRU[string, int](10)
	c.put("keep", 1, 6)
	c.put("big", 2, 11)
	if _, ok := c.get("big"); ok {
		t.Error("oversized entry stored")
	}
	if _, ok := c.get("keep"); !ok || c.bytes() != 6 {
		t.Error("an oversized put evicted other entries")
	}
}

func TestLRUWithNoBudgetStoresNothing(t *testing.T) {
	for _, budget := range []int64{0, -1} {
		c := newLRU[string, int](budget)
		c.put("a", 1, 1)
		if _, ok := c.get("a"); ok || c.len() != 0 {
			t.Errorf("budget %d stored an entry", budget)
		}
	}
}

func TestLRUIsSafeForConcurrentUse(t *testing.T) {
	c := newLRU[int, int](64)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				c.put((g*7+i)%40, i, 4)
				c.get(i % 40)
			}
		}()
	}
	wg.Wait()
	if c.bytes() > 64 {
		t.Errorf("holds %d bytes, budget 64", c.bytes())
	}
}

func TestFlightSharesOneLoadPerKey(t *testing.T) {
	var f flight[string, int]
	var runs atomic.Int64
	release := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]int, 8)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := f.do(context.Background(), "k", func() (int, error) {
				runs.Add(1)
				<-release
				return 42, nil
			})
			if err != nil {
				t.Error(err)
			}
			results[i] = v
		}()
	}
	waitFor(t, func() bool { return runs.Load() == 1 })
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	if runs.Load() != 1 {
		t.Errorf("load ran %d times, want 1", runs.Load())
	}
	for i, v := range results {
		if v != 42 {
			t.Errorf("caller %d got %d, want 42", i, v)
		}
	}
}

func TestFlightDoesNotKeepResults(t *testing.T) {
	var f flight[string, int]
	boom := errors.New("boom")
	var runs int
	for i := range 3 {
		_, err := f.do(context.Background(), "k", func() (int, error) {
			runs++
			return 0, boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("call %d: error = %v, want boom", i, err)
		}
	}
	if runs != 3 {
		t.Errorf("load ran %d times, want 3", runs)
	}
}

func TestFlightRunsDifferentKeysTogether(t *testing.T) {
	var f flight[string, int]
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var wg sync.WaitGroup
	for _, key := range []string{"a", "b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.do(context.Background(), key, func() (int, error) {
				started <- struct{}{}
				<-release
				return 0, nil
			})
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("loads of different keys did not run together")
		}
	}
	close(release)
	wg.Wait()
}

func TestFlightWaiterStopsWhenItsContextEnds(t *testing.T) {
	var f flight[string, int]
	release := make(chan struct{})
	started := make(chan struct{})
	go f.do(context.Background(), "k", func() (int, error) {
		close(started)
		<-release
		return 1, nil
	})
	<-started
	ctx, cancel := context.WithTimeout(context.Background(),
		20*time.Millisecond)
	defer cancel()
	_, err := f.do(ctx, "k", func() (int, error) { return 2, nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want context.DeadlineExceeded", err)
	}
	close(release)
}

func TestFlightRetriesWhenTheLeaderIsCanceled(t *testing.T) {
	var f flight[string, int]
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	started := make(chan struct{})
	leaderDone := make(chan error, 1)
	go func() {
		_, err := f.do(leaderCtx, "k", func() (int, error) {
			close(started)
			<-leaderCtx.Done()
			return 0, leaderCtx.Err()
		})
		leaderDone <- err
	}()
	<-started
	followerDone := make(chan int, 1)
	go func() {
		v, err := f.do(context.Background(), "k", func() (int, error) {
			return 7, nil
		})
		if err != nil {
			t.Error(err)
		}
		followerDone <- v
	}()
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Errorf("leader error = %v, want context.Canceled", err)
	}
	select {
	case v := <-followerDone:
		if v != 7 {
			t.Errorf("follower got %d, want 7", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("follower did not finish")
	}
}

func TestFlightReleasesWaitersWhenTheLoadPanics(t *testing.T) {
	var f flight[string, int]
	started := make(chan struct{})
	release := make(chan struct{})
	go func() {
		defer func() { recover() }()
		f.do(context.Background(), "k", func() (int, error) {
			close(started)
			<-release
			panic("boom")
		})
	}()
	<-started
	done := make(chan error, 1)
	go func() {
		_, err := f.do(context.Background(), "k", func() (int, error) {
			return 1, nil
		})
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, errLoadPanicked) {
			t.Errorf("error = %v, want errLoadPanicked", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter hung after the load panicked")
	}
}

// waitFor polls cond for up to two seconds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(time.Millisecond)
	}
}
