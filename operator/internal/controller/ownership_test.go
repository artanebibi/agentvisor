package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

func (s *scenario) grant(epoch int64) {
	s.t.Helper()
	task := s.task()
	task.Status.OwnerCluster, task.Status.GrantedEpoch = "east", epoch
	if err := k8s.Status().Update(s.t.Context(), task); err != nil {
		s.t.Fatal(err)
	}
}

func (s *scenario) wantNoPod() {
	s.t.Helper()
	err := k8s.Get(s.t.Context(), client.ObjectKey{Namespace: "default", Name: s.task().Status.PodName}, &corev1.Pod{})
	if !apierrors.IsNotFound(err) {
		s.t.Fatalf("expected no pod, got %v", err)
	}
}

func TestReplicatedTaskWaitsForTheWitnessBeforeEveryPod(t *testing.T) {
	s := start(t, "owned", func(task *v1alpha1.AgentTask) { task.Spec.Replication = &v1alpha1.Replication{Peer: "west"} })
	s.reconcile()
	s.reconcile()
	s.wantNoPod()
	s.wantPhase(v1alpha1.PhasePending, "WaitingForOwnership")
	s.grant(1)
	s.reconcile()
	if err := k8s.Delete(t.Context(), s.pod(), client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	s.setPhase(v1alpha1.PhaseResuming, 2)
	s.reconcile()
	s.wantNoPod()
	s.wantPhase(v1alpha1.PhaseResuming, "WaitingForOwnership")
	s.grant(2)
	s.reconcile()
	s.pod()
}

func (s *scenario) setPhase(phase v1alpha1.AgentTaskPhase, epoch int64) {
	s.t.Helper()
	task := s.task()
	task.Status.Phase, task.Status.Epoch, task.Status.PodName = phase, epoch, podName(task, epoch)
	if err := k8s.Status().Update(s.t.Context(), task); err != nil {
		s.t.Fatal(err)
	}
}
