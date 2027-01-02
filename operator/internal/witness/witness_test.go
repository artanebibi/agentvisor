package witness

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func open(t *testing.T) *Witness {
	t.Helper()
	endpoint := os.Getenv("TEST_WITNESS")
	if endpoint == "" {
		t.Skip("TEST_WITNESS is not set")
	}
	w, err := Open(endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w
}

func TestOnlyOneClusterWinsARace(t *testing.T) {
	east, west := open(t), open(t)
	from := &Owner{Cluster: "east", Epoch: 1}
	for round := range 200 {
		task := fmt.Sprintf("race-%d", round)
		if _, err := east.Own(t.Context(), task, "east", 1); err != nil {
			t.Fatal(err)
		}
		var wins atomic.Int32
		var winner atomic.Pointer[Owner]
		var start, done sync.WaitGroup
		start.Add(1)
		for client, w := range []*Witness{east, west, east, west} {
			done.Go(func() {
				start.Wait()
				to := &Owner{Cluster: fmt.Sprintf("client-%d", client), Epoch: 2}
				if changed, _, err := w.Change(t.Context(), task, from, to); err != nil {
					t.Error(err)
				} else if changed {
					wins.Add(1)
					winner.Store(to)
				}
			})
		}
		start.Done()
		done.Wait()
		owner, err := west.Owner(t.Context(), task)
		if err != nil || wins.Load() != 1 || *owner != *winner.Load() {
			t.Fatalf("round %d: %d winners, the owner is %+v (%v)", round, wins.Load(), owner, err)
		}
	}
}

func TestOwnNeverTakesATaskFromAnotherCluster(t *testing.T) {
	w := open(t)
	for _, step := range []struct {
		cluster string
		epoch   int64
		want    Owner
	}{
		{"east", 1, Owner{"east", 1}},
		{"east", 3, Owner{"east", 3}},
		{"east", 2, Owner{"east", 3}},
		{"west", 9, Owner{"east", 3}},
	} {
		if got, err := w.Own(t.Context(), "own", step.cluster, step.epoch); err != nil || got != step.want {
			t.Fatalf("%+v: got %+v %v", step, got, err)
		}
	}
	if err := w.Release(t.Context(), "own", "west"); err != nil {
		t.Fatal(err)
	}
	if owner, _ := w.Owner(t.Context(), "own"); owner == nil {
		t.Fatal("west deleted a key that belongs to east")
	}
	if err := w.Release(t.Context(), "own", "east"); err != nil {
		t.Fatal(err)
	}
	if owner, _ := w.Owner(t.Context(), "own"); owner != nil {
		t.Fatalf("the task still has an owner: %+v", owner)
	}
}

func TestLeaseEndsWithoutRenewal(t *testing.T) {
	w := open(t)
	id, err := w.StartLease(t.Context(), "lonely", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		time.Sleep(time.Second)
		if err := w.RenewLease(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	if held, err := w.HasLease(t.Context(), "lonely"); err != nil || !held {
		t.Fatalf("the renewed lease is gone (%v)", err)
	}
	for range 100 {
		if held, _ := w.HasLease(t.Context(), "lonely"); !held {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := w.RenewLease(t.Context(), id); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("got %v", err)
	}
}
