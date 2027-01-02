package replication

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/controller"
)

type cluster struct {
	side
	name    string
	k8s     client.Client
	tasks   *Tasks
	moves   *MigrationReconciler
	shipper *Shipper
	url     string
	down    bool
}

func newCluster(t *testing.T, name, peer string) *cluster {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	c := &cluster{side: open(t, name), name: name}
	c.k8s = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.AgentTask{}, &v1alpha1.AgentMigration{}).
		WithObjects(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db"}}).Build()
	keeper := keep(t, c.side, name, 30*time.Second, 2*time.Second)
	c.shipper = &Shipper{Store: c.store}
	known := &Peer{}
	known.name.Store(peer)
	c.tasks = &Tasks{Reader: c.k8s, Writer: c.k8s, Store: c.store, Keeper: keeper, Namespace: "ns"}
	c.moves = &MigrationReconciler{Client: c.k8s, Reader: c.k8s, Store: c.store, Keeper: keeper, Shipper: c.shipper, Peer: known}
	handler := Handler(c.store, c.tasks, func(*http.Request) (string, error) { return peer, nil })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	c.url = server.URL
	return c
}

func twoClusters(t *testing.T) (*cluster, *cluster) {
	t.Helper()
	east, west := newCluster(t, "east", "west"), newCluster(t, "west", "east")
	east.shipper.client = &Client{Endpoint: west.url, HTTP: http.DefaultClient}
	west.shipper.client = &Client{Endpoint: east.url, HTTP: http.DefaultClient}
	return east, west
}

func (c *cluster) get(name string) *v1alpha1.AgentTask {
	c.t.Helper()
	task := &v1alpha1.AgentTask{}
	if err := c.k8s.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: name}, task); err != nil {
		c.t.Fatal(err)
	}
	return task
}

func (c *cluster) set(name string, change func(*v1alpha1.AgentTaskStatus)) {
	c.t.Helper()
	task := c.get(name)
	change(&task.Status)
	if err := c.k8s.Status().Update(context.Background(), task); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) own(name, id string, epoch int64) {
	c.t.Helper()
	task := c.get(name)
	task.Status.TaskID, task.Status.Epoch = id, epoch
	r := &TaskReconciler{Client: c.k8s, Store: c.store, Keeper: c.tasks.Keeper}
	if mine, err := r.own(context.Background(), task); err != nil || !mine || task.Status.GrantedEpoch != epoch {
		c.t.Fatalf("%s does not own epoch %d: %v %v", c.name, epoch, mine, err)
	}
	c.claim(id, int(epoch))
	c.exec("INSERT INTO replicated_task (task_id) VALUES ($1) ON CONFLICT DO NOTHING", id)
	c.set(name, func(s *v1alpha1.AgentTaskStatus) {
		*s = task.Status
		s.Phase = v1alpha1.PhaseRunning
	})
}

func (c *cluster) launch(name, peer string) string {
	c.t.Helper()
	task := &v1alpha1.AgentTask{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}, Spec: v1alpha1.AgentTaskSpec{
		Image: "agent", DatabaseSecretRef: v1alpha1.SecretKeyRef{Name: "db", Key: "uri"}, Replication: &v1alpha1.Replication{Peer: peer},
	}}
	if err := c.k8s.Create(context.Background(), task); err != nil {
		c.t.Fatal(err)
	}
	id := name + "-id"
	c.own(name, id, 1)
	definition, _ := json.Marshal(Definition{Namespace: "ns", Name: name, Spec: task.Spec})
	if err := c.store.Register(context.Background(), id, string(definition)); err != nil {
		c.t.Fatal(err)
	}
	return id
}

func (c *cluster) ship(id string) {
	c.t.Helper()
	tasks, err := c.store.Replicated(context.Background())
	if err != nil {
		c.t.Fatal(err)
	}
	for _, task := range tasks {
		if task.ID == id {
			if err := c.shipper.Ship(context.Background(), task); err != nil {
				c.t.Fatal(err)
			}
		}
	}
}

func (c *cluster) move(name, task, target string) {
	c.t.Helper()
	if err := c.k8s.Create(context.Background(), &v1alpha1.AgentMigration{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
		Spec:       v1alpha1.AgentMigrationSpec{TaskRef: task, TargetPeer: target, TimeoutSeconds: 300},
	}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) until(move string, phase v1alpha1.AgentMigrationPhase, between func()) *v1alpha1.AgentMigration {
	c.t.Helper()
	found := &v1alpha1.AgentMigration{}
	key := client.ObjectKey{Namespace: "ns", Name: move}
	for range 30 {
		if _, err := c.moves.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
			c.t.Fatal(err)
		}
		if err := c.k8s.Get(context.Background(), key, found); err != nil {
			c.t.Fatal(err)
		}
		if found.Status.Phase == phase {
			return found
		}
		if between != nil {
			between()
		}
	}
	c.t.Fatalf("the migration is %s (%s), not %s", found.Status.Phase, found.Status.Message, phase)
	return nil
}

func (c *cluster) pause(name string) {
	if c.get(name).Status.Migration != "" {
		c.set(name, func(s *v1alpha1.AgentTaskStatus) { s.Phase = v1alpha1.PhasePaused })
	}
}

func TestTaskMovesBackAndForth(t *testing.T) {
	east, west := twoClusters(t)
	name := "pingpong"
	id := east.launch(name, "west")
	from, to, epoch, step := east, west, int64(1), 1
	for round := range 6 {
		from.step(id, int(epoch), step)
		step++
		from.ship(id)
		from.step(id, int(epoch), step)
		step++
		move := "move-" + from.name + string(rune('a'+round))
		from.move(move, name, to.name)
		from.until(move, v1alpha1.MigrationHandover, func() { from.pause(name); from.ship(id) })
		if err := from.tryStep(id, int(epoch), step); !isStale(err) {
			t.Fatalf("the paused agent could still write: %v", err)
		}
		from.until(move, v1alpha1.MigrationDone, func() {
			adopted := to.get(name)
			if adopted.Spec.Replication.Peer != from.name || adopted.Annotations[controller.AdoptTaskAnnotation] != id {
				t.Fatalf("adopted as %+v %+v", adopted.Spec, adopted.Annotations)
			}
			if to.get(name).Status.Phase != v1alpha1.PhaseRunning {
				to.own(name, id, epoch+2)
			}
		})
		if gone := from.get(name).Status; gone.Phase != v1alpha1.PhaseMovedAway || gone.OwnerCluster != to.name || gone.Migration != "" {
			t.Fatalf("the old cluster shows %+v", gone)
		}
		epoch += 2
		from, to = to, from
	}
	from.step(id, int(epoch), step)
	from.ship(id)
	pair{east: from.side, west: to.side}.wantSame(t, id)
	if steps := from.number("SELECT count(*) FROM llm_journal WHERE task_id = $1", id); steps != int64(step) {
		t.Fatalf("%d of %d steps are left", steps, step)
	}
}

func TestMoveIsCancelledBeforeTheHandover(t *testing.T) {
	for _, phase := range []v1alpha1.AgentMigrationPhase{v1alpha1.MigrationPausing, v1alpha1.MigrationFinalSync} {
		east, west := twoClusters(t)
		name := "cancel-" + strings.ToLower(string(phase))
		id := east.launch(name, "west")
		east.step(id, 1, 1)
		east.ship(id)
		east.move("m", name, "west")
		east.until("m", phase, func() {
			if phase == v1alpha1.MigrationFinalSync {
				east.pause(name)
			}
		})
		if phase == v1alpha1.MigrationFinalSync {
			west.down = true
			_, _ = east.moves.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "m"}})
		}
		found := &v1alpha1.AgentMigration{}
		if err := east.k8s.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "m"}, found); err != nil {
			t.Fatal(err)
		}
		if err := east.k8s.Delete(t.Context(), found); err != nil {
			t.Fatal(err)
		}
		east.until("m", v1alpha1.MigrationFailed, nil)
		status := east.get(name).Status
		if status.Migration != "" {
			t.Fatalf("%s: the task still waits for the move", phase)
		}
		east.own(name, id, status.Epoch+1)
		east.step(id, int(status.Epoch+1), 2)
		if owner, err := east.tasks.Keeper.Owner(t.Context(), id); err != nil || owner.Cluster != "east" {
			t.Fatalf("the witness names %+v (%v)", owner, err)
		}
	}
}

func TestOwnerIsFoundWhenTheStartMessageIsLost(t *testing.T) {
	east, west := twoClusters(t)
	name := "lost-message"
	id := east.launch(name, "west")
	east.step(id, 1, 1)
	east.ship(id)
	east.move("m", name, "west")
	east.until("m", v1alpha1.MigrationHandover, func() { east.pause(name); east.ship(id) })
	west.down = true
	for range 3 {
		if _, err := east.moves.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "m"}}); err != nil {
			t.Fatal(err)
		}
	}
	east.until("m", v1alpha1.MigrationHandover, nil)
	if err := west.tasks.adoptForgotten(t.Context()); err != nil {
		t.Fatal(err)
	}
	west.own(name, id, 3)
	west.step(id, 3, 2)
	if err := west.k8s.Delete(t.Context(), west.get(name)); err != nil {
		t.Fatal(err)
	}
	if err := west.tasks.adoptForgotten(t.Context()); err != nil {
		t.Fatal(err)
	}
	west.down = false
	east.until("m", v1alpha1.MigrationDone, nil)
	if err := west.k8s.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, &v1alpha1.AgentTask{}); err == nil {
		t.Fatal("a deleted task came back")
	}
}

func TestMoveIsRefusedWithAReason(t *testing.T) {
	east, west := twoClusters(t)
	east.launch("refused", "west")
	if err := west.k8s.Delete(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db"}}); err != nil {
		t.Fatal(err)
	}
	east.move("no-secret", "refused", "west")
	east.move("no-task", "unknown", "west")
	east.move("no-peer", "refused", "north")
	for move, want := range map[string]string{"no-secret": "Secret db does not exist", "no-task": "does not exist", "no-peer": "north"} {
		if got := east.until(move, v1alpha1.MigrationFailed, nil).Status.Message; !strings.Contains(got, want) {
			t.Fatalf("%s: %q", move, got)
		}
	}
	if status := east.get("refused").Status; status.Phase != v1alpha1.PhaseRunning || status.Migration != "" {
		t.Fatalf("the task was disturbed: %+v", status)
	}
}
