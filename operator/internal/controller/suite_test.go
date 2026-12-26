package controller

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	agentsv1alpha1 "github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

var k8s client.Client

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../config/crd/bases"},
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{"../../config/webhook/webhook.yaml"}},
	}
	config, err := env.Start()
	if err != nil {
		fmt.Println("cannot start the test API server:", err)
		return 1
	}
	defer func() { _ = env.Stop() }()

	scheme := clientgoscheme.Scheme
	if err := agentsv1alpha1.AddToScheme(scheme); err != nil {
		fmt.Println(err)
		return 1
	}
	if k8s, err = client.New(config, client.Options{Scheme: scheme}); err != nil {
		fmt.Println(err)
		return 1
	}
	options := env.WebhookInstallOptions
	server := webhook.NewServer(webhook.Options{
		Host: options.LocalServingHost, Port: options.LocalServingPort, CertDir: options.LocalServingCertDir,
	})
	(&EvictionHandler{Reader: k8s, Writer: k8s}).Register(server)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() {
		if err := server.Start(ctx); err != nil {
			fmt.Println("the webhook server stopped:", err)
		}
	}()
	for range 100 {
		if server.StartedChecker()(nil) == nil {
			return m.Run()
		}
		time.Sleep(50 * time.Millisecond)
	}
	fmt.Println("the webhook server did not start")
	return 1
}
