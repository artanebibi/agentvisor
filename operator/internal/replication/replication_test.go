package replication

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/artanebibi/agentvisor/operator/internal/state"
)

type side struct {
	t     *testing.T
	store *state.Store
	pool  *pgxpool.Pool
}

func open(t *testing.T, name string) side {
	t.Helper()
	server := os.Getenv("TEST_DATABASE_SERVER")
	if server == "" {
		t.Skip("TEST_DATABASE_SERVER is not set")
	}
	store, err := state.Open(t.Context(), server+"/"+name)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(t.Context(), server+"/"+name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close(); pool.Close() })
	s := side{t, store, pool}
	s.exec(`INSERT INTO cluster_lease (cluster, valid_until) VALUES ($1, 'infinity')
		ON CONFLICT (only_row) DO UPDATE SET valid_until = EXCLUDED.valid_until`, name)
	return s
}

func (s side) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := s.pool.Exec(context.Background(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s side) number(sql string, args ...any) int64 {
	s.t.Helper()
	var n int64
	if err := s.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s side) claim(task string, epoch int) {
	s.t.Helper()
	s.exec(`INSERT INTO task_owner (task_id, epoch, owner_pod) VALUES ($1, $2, 'pod')
		ON CONFLICT (task_id) DO UPDATE SET epoch = $2, owner_pod = 'pod'`, task, epoch)
}

func (s side) step(task string, epoch, step int) {
	s.t.Helper()
	if err := s.tryStep(task, epoch, step); err != nil {
		s.t.Fatal(err)
	}
}

func (s side) tryStep(task string, epoch, step int) error {
	tx, err := s.pool.Begin(context.Background())
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{"SELECT set_config('agentvisor.epoch', $1, true)", []any{fmt.Sprint(epoch)}},
		{"INSERT INTO checkpoints (thread_id, checkpoint_id, checkpoint) VALUES ($1, $2, '{\"v\": 1.50, \"b\": 2, \"a\": 1}')", []any{task, fmt.Sprintf("%06d", step)}},
		{"INSERT INTO checkpoint_blobs (thread_id, channel, version, type, blob) VALUES ($1, 'x', $2, 'bytes', $3)", []any{task, fmt.Sprint(step), []byte{0, 255, byte(step), '\\', '"'}}},
		{"INSERT INTO checkpoint_writes (thread_id, checkpoint_id, task_id, idx, channel, blob) VALUES ($1, $2, 'other', 0, 'x', $3)", []any{task, fmt.Sprintf("%06d", step), []byte("é☃")}},
		{"INSERT INTO llm_journal (task_id, scope, step, call_index, epoch, response) VALUES ($1, '', $2, 0, $3, $4)", []any{task, step, epoch, "{\"z\": 1e5,   \"a\": \"<é&☃\u2028>\",\n \"a\": 1.0}"}},
		{"INSERT INTO workspace_file (task_id, path, epoch, content) VALUES ($1, $2, $3, 'x')", []any{task, fmt.Sprintf("f%d", step), epoch}},
		{"DELETE FROM workspace_file WHERE task_id = $1 AND path = $2", []any{task, fmt.Sprintf("f%d", step-1)}},
	} {
		if _, err := tx.Exec(context.Background(), statement.sql, statement.args...); err != nil {
			return err
		}
	}
	return tx.Commit(context.Background())
}

func (s side) task(id string) state.Task {
	s.t.Helper()
	tasks, err := s.store.Replicated(context.Background())
	if err != nil {
		s.t.Fatal(err)
	}
	for _, task := range tasks {
		if task.ID == id {
			return task
		}
	}
	s.t.Fatalf("task %s is not replicated", id)
	return state.Task{}
}

func (s side) summary(task string) *state.Summary {
	s.t.Helper()
	summary, err := s.store.Summary(context.Background(), task)
	if err != nil {
		s.t.Fatal(err)
	}
	return summary
}

type pair struct {
	east, west side
	shipper    *Shipper
}

func connect(t *testing.T) pair {
	t.Helper()
	east, west := open(t, "east"), open(t, "west")
	server := httptest.NewServer(Handler(west.store, nil, func(*http.Request) (string, error) { return "east", nil }))
	t.Cleanup(server.Close)
	return pair{east, west, &Shipper{Store: east.store, client: &Client{Endpoint: server.URL, HTTP: server.Client()}}}
}

func (p pair) register(t *testing.T, epoch int) string {
	t.Helper()
	task := strings.ToLower(t.Name())
	if epoch > 0 {
		p.east.claim(task, epoch)
	}
	if err := p.east.store.Register(t.Context(), task, `{"name": "x"}`); err != nil {
		t.Fatal(err)
	}
	return task
}

func (p pair) ship(t *testing.T, task string) {
	t.Helper()
	if err := p.shipper.Ship(t.Context(), p.east.task(task)); err != nil {
		t.Fatal(err)
	}
}

func (p pair) wantSame(t *testing.T, task string) {
	t.Helper()
	here, there := p.east.summary(task), p.west.summary(task)
	if !reflect.DeepEqual(here, there) {
		t.Fatalf("the copy differs:\neast %+v\nwest %+v", here, there)
	}
	if here.Tables["llm_journal"].Rows == 0 {
		t.Fatal("nothing was compared")
	}
}

func TestCopyThenChangesGiveTheSameState(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	p.east.step(task, 1, 1)
	p.ship(t, task)
	p.wantSame(t, task)
	before := p.west.number("SELECT xmin::text::bigint FROM llm_journal WHERE task_id = $1", task)
	for step := 2; step < 300; step++ {
		p.east.step(task, 1, step)
	}
	p.ship(t, task)
	p.wantSame(t, task)
	if p.west.number("SELECT min(xmin::text::bigint) FROM llm_journal WHERE task_id = $1", task) != before {
		t.Fatal("the first step was written again")
	}
	if left := p.east.number("SELECT count(*) FROM outbox WHERE task_id = $1", task); left != 0 {
		t.Fatalf("%d acknowledged rows are still in the outbox", left)
	}
	if echo := p.west.number("SELECT count(*) FROM outbox WHERE task_id = $1", task); echo != 0 {
		t.Fatalf("the copy made %d outbox rows of its own", echo)
	}
}

func TestSameBatchTwiceChangesNothing(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	p.ship(t, task)
	p.east.step(task, 1, 1)
	changes, err := p.east.store.Outbox(t.Context(), task, *p.east.task(task).Acked, 100, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, _, err := p.shipper.client.Apply(t.Context(), task, 1, changes); err != nil {
			t.Fatal(err)
		}
		p.wantSame(t, task)
	}
}

func TestMissingRowsAreRefusedAndRepaired(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	p.ship(t, task)
	p.east.step(task, 1, 1)
	after := *p.east.task(task).Acked
	changes, err := p.east.store.Outbox(t.Context(), task, after+1, 100, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var gap *state.GapError
	if _, _, err := p.shipper.client.Apply(t.Context(), task, 1, changes); !errors.As(err, &gap) || *gap.Applied != after {
		t.Fatalf("got %v", err)
	}
	p.ship(t, task)
	p.wantSame(t, task)

	for _, name := range []string{"replica", "llm_journal"} {
		p.west.exec("DELETE FROM task_owner WHERE task_id = $1", task)
		p.west.exec("DELETE FROM "+name+" WHERE task_id = $1", task)
	}
	p.east.step(task, 1, 2)
	p.ship(t, task)
	p.ship(t, task)
	p.wantSame(t, task)
}

func TestFullCopyRemovesLeftovers(t *testing.T) {
	p := connect(t)
	task := p.register(t, 5)
	p.west.claim(task, 2)
	p.west.exec("INSERT INTO replicated_task (task_id) VALUES ($1)", task)
	p.west.step(task, 2, 900)
	p.east.step(task, 5, 1)
	p.ship(t, task)
	p.wantSame(t, task)
	if p.west.number("SELECT count(*) FROM replicated_task WHERE task_id = $1", task) != 0 {
		t.Fatal("west still thinks it is the source")
	}
}

func TestClusterThatLostTheTaskCannotOverwriteIt(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	p.east.step(task, 1, 1)
	p.ship(t, task)
	p.west.claim(task, 2)
	p.west.step(task, 2, 2)
	before := p.west.summary(task)
	p.east.step(task, 1, 3)
	if err := p.shipper.Ship(t.Context(), p.east.task(task)); !errors.Is(err, state.ErrNotSource) {
		t.Fatalf("got %v", err)
	}
	if _, _, err := p.shipper.client.Copy(t.Context(), p.east.store, task); !errors.Is(err, state.ErrNotSource) {
		t.Fatalf("got %v", err)
	}
	if after := p.west.summary(task); !reflect.DeepEqual(before, after) {
		t.Fatalf("west changed from %+v to %+v", before, after)
	}
}

func TestCutOffCopyChangesNothing(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	p.east.step(task, 1, 1)
	p.ship(t, task)
	before := p.west.summary(task)
	body := strings.NewReader(`{"epoch":1,"seq":99}` + "\n" + `{"change":{"kind":"llm_journal","payload":"{}"}}`)
	response, err := http.Post(p.shipper.client.Endpoint+"/v1/tasks/"+task+"/copy", "", body)
	if err != nil || response.StatusCode != http.StatusInternalServerError {
		t.Fatalf("got %v %v", response, err)
	}
	if after := p.west.summary(task); !reflect.DeepEqual(before, after) {
		t.Fatal("half a copy was saved")
	}
}

func TestDefinitionIsCopiedBeforeTheAgentStarts(t *testing.T) {
	p := connect(t)
	task := p.register(t, 0)
	p.ship(t, task)
	if p.west.number("SELECT count(*) FROM task_definition WHERE task_id = $1", task) != 1 {
		t.Fatal("west does not have the definition")
	}
	last := p.east.task(task).Last
	p.register(t, 0)
	if p.east.task(task).Last != last {
		t.Fatal("an unchanged definition was sent again")
	}
}

func TestShippingWhileTheAgentWorks(t *testing.T) {
	p := connect(t)
	task := p.register(t, 1)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() { _ = p.shipper.Start(ctx); close(stopped) }()
	for step := 1; step <= 300; step++ {
		p.east.step(task, 1, step)
		if step%50 == 0 {
			steps := p.west.number("SELECT count(*) FROM llm_journal WHERE task_id = $1", task)
			files := p.west.number("SELECT count(*) FROM checkpoints WHERE thread_id = $1", task)
			reported := p.east.task(task)
			reached, err := p.west.store.Applied(t.Context(), task)
			if err != nil || (reached != nil && reported.Last-*reached > reported.Lag()) {
				t.Fatalf("west reached %v of %d, but the reported lag is %d (%v)", reached, reported.Last, reported.Lag(), err)
			}
			if steps > int64(step) || files < steps {
				t.Fatalf("west has %d steps and %d checkpoints after %d steps", steps, files, step)
			}
		}
	}
	for range 100 {
		if p.east.task(task).Lag() == 0 && p.east.task(task).Acked != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	<-stopped
	p.wantSame(t, task)
}

func certificate(t *testing.T, dir, name string, ca *x509.Certificate, caKey *rsa.PrivateKey) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	if ca == nil {
		template.IsCA, template.BasicConstraintsValid, template.KeyUsage = true, true, x509.KeyUsageCertSign
		ca, caKey = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for file, block := range map[string]*pem.Block{
		"tls.crt": {Type: "CERTIFICATE", Bytes: der},
		"tls.key": {Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)},
		"ca.crt":  {Type: "CERTIFICATE", Bytes: ca.Raw},
	} {
		if err := os.WriteFile(filepath.Join(dir, file), pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return parsed, key
}

func TestOnlyThePeerCanConnect(t *testing.T) {
	dir := t.TempDir()
	ca, key := certificate(t, dir+"/ca", "ca", nil, nil)
	_, _ = certificate(t, dir+"/other-ca", "ca", nil, nil)
	strangers, strangersKey := certificate(t, dir+"/strangers", "ca", nil, nil)
	for _, name := range []string{"east", "west", "north"} {
		certificate(t, dir+"/"+name, name, ca, key)
	}
	certificate(t, dir+"/fake", "east", strangers, strangersKey)
	if err := os.WriteFile(dir+"/fake/ca.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewUnstartedServer(Handler(nil, nil, CallerIs(func() string { return "east" })))
	server.TLS = ServerTLS(dir + "/west")
	server.StartTLS()
	defer server.Close()
	endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	ping := func(peer, certs string) error {
		client, err := NewClient(endpoint, peer, dir+"/"+certs)
		if err != nil {
			t.Fatal(err)
		}
		return client.Ping(t.Context())
	}
	if err := ping("west", "east"); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"another cluster": ping("west", "north"), "another CA": ping("west", "fake"), "wrong server": ping("north", "east"),
	} {
		if err == nil {
			t.Errorf("%s could connect", name)
		}
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	plain := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	if response, err := plain.Get(endpoint + "/v1/ping"); err == nil {
		t.Errorf("a client without a certificate got %s", response.Status)
	}
}
