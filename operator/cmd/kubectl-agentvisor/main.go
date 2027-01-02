package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

const usage = `usage: kubectl agentvisor migrate <task> --to <cluster> [-n <namespace>] [--timeout <seconds>]`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) < 2 || args[0] != "migrate" || args[1] == "" || args[1][0] == '-' {
		return fmt.Errorf("%s", usage)
	}
	task := args[1]
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	target := flags.String("to", "", "cluster that should run the task")
	namespace := flags.String("n", "", "namespace of the task")
	timeout := flags.Int("timeout", 300, "seconds after which the move is cancelled")
	if err := flags.Parse(args[2:]); err != nil {
		return err
	}
	if *target == "" || flags.NArg() != 0 {
		return fmt.Errorf("%s", usage)
	}

	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), nil)
	if *namespace == "" {
		found, _, err := loader.Namespace()
		if err != nil {
			return err
		}
		*namespace = found
	}
	config, err := loader.ClientConfig()
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	cluster, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	move := &v1alpha1.AgentMigration{
		ObjectMeta: metav1.ObjectMeta{Namespace: *namespace, GenerateName: task + "-to-" + *target + "-"},
		Spec:       v1alpha1.AgentMigrationSpec{TaskRef: task, TargetPeer: *target, TimeoutSeconds: int32(*timeout)},
	}
	if err := cluster.Create(ctx, move); err != nil {
		return err
	}
	fmt.Printf("started migration %s (to cancel: kubectl delete agentmigration %s -n %s)\n", move.Name, move.Name, *namespace)
	return follow(ctx, cluster, move)
}

func follow(ctx context.Context, cluster client.Client, move *v1alpha1.AgentMigration) error {
	var phase v1alpha1.AgentMigrationPhase
	for {
		if err := cluster.Get(ctx, client.ObjectKeyFromObject(move), move); err != nil {
			return err
		}
		if status := move.Status; status.Phase != phase {
			phase = status.Phase
			fmt.Println(phase)
		}
		switch phase {
		case v1alpha1.MigrationDone:
			fmt.Printf("%s now runs in %s: paused after %s s, last changes sent in %s s, working again after %s s\n",
				move.Spec.TaskRef, move.Spec.TargetPeer, move.Status.PauseSeconds, move.Status.FinalSyncSeconds, move.Status.HandoverSeconds)
			return nil
		case v1alpha1.MigrationFailed:
			return fmt.Errorf("the task was not moved: %s", move.Status.Message)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("stopped watching, the migration goes on")
		case <-time.After(200 * time.Millisecond):
		}
	}
}
