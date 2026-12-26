package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentsv1alpha1 "github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

type AgentTaskReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/finalizers,verbs=update

func (r *AgentTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return ctrl.Result{}, nil
}

func (r *AgentTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentsv1alpha1.AgentTask{}).
		Named("agenttask").
		Complete(r)
}
