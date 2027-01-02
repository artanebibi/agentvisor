package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/replication"
	"github.com/artanebibi/agentvisor/operator/internal/state"
	"github.com/artanebibi/agentvisor/operator/internal/witness"
)

func main() {
	listen := flag.String("listen", ":7443", "address for the peer cluster")
	certs := flag.String("certs", "/peer", "folder with tls.crt, tls.key and ca.crt")
	witnessCerts := flag.String("witness-certs", "/witness", "folder with the certificates for the witness")
	namespace := flag.String("namespace", os.Getenv("NAMESPACE"), "namespace with the replicated tasks")
	secret := flag.String("database-secret", "postgres-app", "secret that DATABASE_URL comes from")
	key := flag.String("database-secret-key", "uri", "key in that secret")
	flag.Parse()

	ctrl.SetLogger(zap.New())
	log := ctrl.Log.WithName("sync")
	fail := func(err error, message string) {
		if err != nil {
			log.Error(err, message)
			os.Exit(1)
		}
	}
	ctx := ctrl.SetupSignalHandler()
	scheme := runtime.NewScheme()
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	store, err := state.Open(ctx, os.Getenv("DATABASE_URL"))
	fail(err, "cannot open the database")
	defer store.Close()
	connect := func(endpoint, peer string) (*replication.Client, error) {
		return replication.NewClient(endpoint, peer, *certs)
	}

	if flag.Arg(0) == "diff" {
		same, err := diff(ctx, scheme, store, connect, *namespace, flag.Arg(1))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		if !same || err != nil {
			os.Exit(1)
		}
		return
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{*namespace: {}}},
		Metrics:                metricsserver.Options{BindAddress: ":8080"},
		HealthProbeBindAddress: ":8081",
	})
	fail(err, "cannot create the manager")
	peer := &replication.Peer{}
	shipper := &replication.Shipper{Store: store}
	cluster, err := replication.ClusterName(*certs)
	fail(err, "cannot read this cluster's name from its certificate")
	keeper := &replication.Keeper{Store: store, Cluster: cluster}
	openWitness := func(endpoint string) (*witness.Witness, error) {
		config, err := replication.ClientTLS(*witnessCerts)
		if err != nil {
			return nil, err
		}
		return witness.Open(endpoint, config)
	}
	fail((&replication.PeerReconciler{
		Client: mgr.GetClient(), Peer: peer, Shipper: shipper, Keeper: keeper, Connect: connect, Witness: openWitness,
	}).SetupWithManager(mgr), "cannot watch the peer")
	fail((&replication.TaskReconciler{
		Client: mgr.GetClient(), Peer: peer, Store: store, Keeper: keeper, DatabaseSecret: v1alpha1.SecretKeyRef{Name: *secret, Key: *key},
	}).SetupWithManager(mgr), "cannot watch the tasks")
	tasks := &replication.Tasks{Reader: mgr.GetAPIReader(), Writer: mgr.GetClient(), Store: store, Keeper: keeper, Namespace: *namespace}
	fail((&replication.MigrationReconciler{
		Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Store: store, Keeper: keeper, Shipper: shipper, Peer: peer,
	}).SetupWithManager(mgr), "cannot watch the migrations")
	fail(mgr.Add(manager.RunnableFunc(tasks.Run)), "cannot look for tasks to take over")
	fail(mgr.Add(shipper), "cannot start sending")
	fail(mgr.Add(keeper), "cannot start renewing the lease")
	server := &http.Server{
		Addr:              *listen,
		Handler:           replication.Handler(store, tasks, replication.CallerIs(peer.Name)),
		TLSConfig:         replication.ServerTLS(*certs),
		ReadHeaderTimeout: 5 * time.Second,
	}
	fail(mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		go func() {
			<-ctx.Done()
			_ = server.Close()
		}()
		if err := server.ListenAndServeTLS("", ""); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})), "cannot listen for the peer")
	fail(mgr.AddHealthzCheck("healthz", healthz.Ping), "cannot add the health check")
	fail(mgr.Start(ctx), "the manager stopped")
}

func diff(ctx context.Context, scheme *runtime.Scheme, store *state.Store, connect func(string, string) (*replication.Client, error), namespace, name string) (bool, error) {
	if name == "" {
		return false, errors.New("usage: sync diff <task>")
	}
	cluster, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		return false, err
	}
	task := &v1alpha1.AgentTask{}
	if err := cluster.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, task); err != nil {
		return false, err
	}
	if task.Spec.Replication == nil {
		return false, fmt.Errorf("task %s is not replicated", name)
	}
	peer := &v1alpha1.ClusterPeer{}
	if err := cluster.Get(ctx, client.ObjectKey{Namespace: namespace, Name: task.Spec.Replication.Peer}, peer); err != nil {
		return false, err
	}
	connection, err := connect(peer.Spec.SyncEndpoint, peer.Name)
	if err != nil {
		return false, err
	}
	here, err := store.Summary(ctx, task.Status.TaskID)
	if err != nil {
		return false, err
	}
	there, err := connection.Summary(ctx, task.Status.TaskID)
	if err != nil {
		return false, err
	}
	if here.Seq == nil || there.Seq == nil {
		return false, errors.New("there is no copy of the task yet")
	}
	fmt.Printf("%-18s %10s %10s\n", "", "here", peer.Name)
	fmt.Printf("%-18s %10d %10d\n", "last change", *here.Seq, *there.Seq)
	same := *here.Seq == *there.Seq
	kinds := make([]string, 0, len(here.Tables))
	for kind := range here.Tables {
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	for _, kind := range kinds {
		verdict := "same"
		if here.Tables[kind] != there.Tables[kind] {
			same, verdict = false, "DIFFERENT"
		}
		fmt.Printf("%-18s %10d %10d  %s\n", kind, here.Tables[kind].Rows, there.Tables[kind].Rows, verdict)
	}
	return same, nil
}
