package controller

import (
	"fmt"
	"os"
	"testing"

	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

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
	return m.Run()
}
