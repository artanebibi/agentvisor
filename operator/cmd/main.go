package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	agentsv1alpha1 "github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
	"github.com/artanebibi/agentvisor/operator/internal/controller"
	// +kubebuilder:scaffold:imports
)

func main() {
	metricsAddr := flag.String("metrics-bind-address", "0", "address of the metrics endpoint, 0 disables it")
	probeAddr := flag.String("health-probe-bind-address", ":8081", "address of the health endpoints")
	leaderElect := flag.Bool("leader-elect", false, "allow only one active operator at a time")
	flag.Parse()

	ctrl.SetLogger(zap.New())
	log := ctrl.Log.WithName("setup")
	fail := func(err error, message string) {
		if err != nil {
			log.Error(err, message)
			os.Exit(1)
		}
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(agentsv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress: *probeAddr,
		LeaderElection:         *leaderElect,
		LeaderElectionID:       "operator.agentvisor.dev",
	})
	fail(err, "cannot create the manager")

	fail((&controller.AgentTaskReconciler{
		Client:         mgr.GetClient(),
		GetAgentStatus: agent.GetStatus,
		PauseAgent:     agent.Pause,
	}).SetupWithManager(mgr), "cannot create the AgentTask controller")
	fail(controller.RegisterTaskMetrics(mgr), "cannot register the task metrics")
	(&controller.EvictionHandler{Reader: mgr.GetAPIReader(), Writer: mgr.GetClient()}).Register(mgr.GetWebhookServer())
	// +kubebuilder:scaffold:builder

	fail(mgr.AddHealthzCheck("healthz", healthz.Ping), "cannot add the health check")
	fail(mgr.AddReadyzCheck("readyz", mgr.GetWebhookServer().StartedChecker()), "cannot add the ready check")
	fail(mgr.Start(ctrl.SetupSignalHandler()), "the manager stopped")
}
