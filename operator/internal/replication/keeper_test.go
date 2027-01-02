package replication

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/state"
	"github.com/artanebibi/agentvisor/operator/internal/witness"
)

func openWitness(t *testing.T) *witness.Witness {
	t.Helper()
	endpoint := os.Getenv("TEST_WITNESS")
	if endpoint == "" {
		t.Skip("TEST_WITNESS is not set")
	}
	w, err := witness.Open(endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w
}

func keep(t *testing.T, s side, cluster string, ttl, margin time.Duration) *Keeper {
	t.Helper()
	keeper := &Keeper{Store: s.store, Cluster: cluster}
	keeper.Configure(openWitness(t), ttl, margin)
	return keeper
}

func replicated(t *testing.T, s side, epoch int) string {
	t.Helper()
	task := strings.ToLower(t.Name())
	s.claim(task, epoch)
	s.exec("INSERT INTO replicated_task (task_id) VALUES ($1)", task)
	return task
}

func isStale(err error) bool {
	var refused *pgconn.PgError
	return errors.As(err, &refused) && refused.Code == "AV001"
}

func TestWritesStopBeforeTheWitnessDropsTheLease(t *testing.T) {
	east := open(t, "east")
	keeper := keep(t, east, "stopping", 5*time.Second, 2*time.Second)
	east.exec("UPDATE cluster_lease SET valid_until = '-infinity'")
	task := replicated(t, east, 1)
	if err := east.tryStep(task, 1, 0); !state.IsLeaseExpired(err) {
		t.Fatalf("a task wrote without a lease: %v", err)
	}
	if err := keeper.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	renewed := time.Now()
	step := 1
	for ; ; step++ {
		err := east.tryStep(task, 1, step)
		if state.IsLeaseExpired(err) {
			break
		}
		if err != nil || time.Since(renewed) > 5*time.Second {
			t.Fatalf("step %d after %s: %v", step, time.Since(renewed), err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if stopped := time.Since(renewed); step == 1 || stopped > 3500*time.Millisecond {
		t.Fatalf("stopped after %d steps and %s", step-1, stopped)
	}
	if held, err := keeper.witness.HasLease(t.Context(), "stopping"); err != nil || !held {
		t.Fatalf("the witness dropped the lease while writes were still possible (%v)", err)
	}
	east.claim("free-"+task, 1)
	east.step("free-"+task, 1, 1)

	if err := keeper.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	east.step(task, 1, step)
}

func TestTaskTakenWhileTheClusterWasAwayIsGivenUp(t *testing.T) {
	east := open(t, "east")
	keeper := keep(t, east, "away", 10*time.Second, 2*time.Second)
	task := replicated(t, east, 1)
	if owner, err := keeper.Own(t.Context(), task, 1); err != nil || owner.Cluster != "away" {
		t.Fatalf("got %+v %v", owner, err)
	}
	if err := keeper.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	east.step(task, 1, 1)

	w := openWitness(t)
	if changed, _, err := w.Change(t.Context(), task, &witness.Owner{Cluster: "away", Epoch: 1}, &witness.Owner{Cluster: "west", Epoch: 2}); err != nil || !changed {
		t.Fatalf("west could not take the task: %v", err)
	}
	east.exec("UPDATE cluster_lease SET valid_until = '-infinity'")
	keeper.Configure(openWitness(t), 10*time.Second, 2*time.Second)
	if err := keeper.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := east.tryStep(task, 1, 2); !isStale(err) {
		t.Fatalf("the old agent got %v", err)
	}
	if east.number("SELECT count(*) FROM replicated_task WHERE task_id = $1", task) != 0 {
		t.Fatal("east still sends changes of a task it lost")
	}
}

func TestUnreachableWitnessDoesNotExtendTheLease(t *testing.T) {
	east := open(t, "east")
	lost, err := witness.Open("http://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	keeper := &Keeper{Store: east.store, Cluster: "cut-off"}
	keeper.Configure(lost, 10*time.Second, 2*time.Second)
	t.Cleanup(lost.Close)
	east.exec("UPDATE cluster_lease SET valid_until = '-infinity'")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := keeper.Renew(ctx); err == nil {
		t.Fatal("the lease was renewed without a witness")
	}
	if east.number("SELECT count(*) FROM cluster_lease WHERE valid_until > now()") != 0 {
		t.Fatal("the lease was extended")
	}
}

func TestPeerConnectionIsReused(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(server.Close)
	opened := 0
	r := &PeerReconciler{Peer: &Peer{}, Shipper: &Shipper{}, Keeper: &Keeper{}, Connect: func(endpoint, _ string) (*Client, error) {
		opened++
		return &Client{Endpoint: endpoint, HTTP: &http.Client{Transport: &http.Transport{}}}, nil
	}, Witness: func(string) (*witness.Witness, error) { return openWitness(t), nil }}
	peer := &v1alpha1.ClusterPeer{}
	peer.Name, peer.Spec.SyncEndpoint = "west", server.URL
	for range 5 {
		if err := r.connect(peer); err != nil {
			t.Fatal(err)
		}
	}
	peer.Spec.SyncEndpoint += "/new"
	if err := r.connect(peer); err != nil || opened != 2 {
		t.Fatalf("opened %d connections (%v)", opened, err)
	}
}
