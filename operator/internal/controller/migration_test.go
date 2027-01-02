package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

func (s *scenario) change(change func(*v1alpha1.AgentTaskStatus)) {
	s.t.Helper()
	task := s.task()
	change(&task.Status)
	if err := k8s.Status().Update(s.t.Context(), task); err != nil {
		s.t.Fatal(err)
	}
}

func pausedForMigration(t *testing.T, name string) *scenario {
	t.Helper()
	s := start(t, name, func(task *v1alpha1.AgentTask) { task.Spec.Replication = &v1alpha1.Replication{Peer: "west"} })
	s.reconcile()
	s.grant(1)
	s.reconcile()
	s.setPod(corev1.PodRunning, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	s.reconcile()
	s.change(func(status *v1alpha1.AgentTaskStatus) { status.Migration = "m" })
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	s.answer = func() (*agent.Status, error) {
		return &agent.Status{TaskID: s.task().Status.TaskID, Epoch: 1, State: agent.StatePaused}, nil
	}
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePaused, "AgentPaused")
	s.reconcile()
	if s.task().Status.Epoch != 1 {
		t.Fatal("the operator started another pod during the migration")
	}
	return s
}

func TestCancelledMigrationContinuesHere(t *testing.T) {
	s := pausedForMigration(t, "cancelled")
	s.change(func(status *v1alpha1.AgentTaskStatus) { status.Migration, status.Epoch = "", 2 })
	s.reconcile()
	s.grant(3)
	s.reconcile()
	if pod := s.pod(); pod.Labels[EpochLabel] != "3" {
		t.Fatalf("got epoch %s", pod.Labels[EpochLabel])
	}
}

func TestMovedTaskStopsHereAndCanComeBack(t *testing.T) {
	s := pausedForMigration(t, "moved")
	s.change(func(status *v1alpha1.AgentTaskStatus) {
		status.Migration, status.Phase, status.OwnerCluster, status.GrantedEpoch = "", v1alpha1.PhaseMovedAway, "west", 0
	})
	old := s.pod()
	s.reconcile()
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseMovedAway, "MovedAway")
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(old), old); err == nil && old.DeletionTimestamp.IsZero() {
		t.Fatal("the old pod still runs")
	}

	task := s.task()
	task.Annotations = map[string]string{AdoptTaskAnnotation: task.Status.TaskID, AdoptEpochAnnotation: "5"}
	if err := k8s.Update(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	s.reconcile()
	s.grant(5)
	s.reconcile()
	if pod := s.pod(); pod.Labels[EpochLabel] != "5" {
		t.Fatalf("got epoch %s", pod.Labels[EpochLabel])
	}
}

func TestAdoptedTaskKeepsItsIDAndEpoch(t *testing.T) {
	s := start(t, "adopted", func(task *v1alpha1.AgentTask) {
		task.Spec.Replication = &v1alpha1.Replication{Peer: "east"}
		task.Annotations = map[string]string{AdoptTaskAnnotation: "from-east", AdoptEpochAnnotation: "7"}
	})
	s.reconcile()
	if status := s.task().Status; status.TaskID != "from-east" || status.Epoch != 7 || status.PodName != "adopted-e7" {
		t.Fatalf("got %+v", status)
	}
	s.grant(7)
	s.reconcile()
	s.setPod(corev1.PodRunning, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseResuming, "AgentStarting")
	s.answer = func() (*agent.Status, error) {
		return &agent.Status{TaskID: "from-east", Epoch: 7, State: "running"}, nil
	}
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
}

func TestTaskWithoutAPodCanMove(t *testing.T) {
	s := start(t, "unscheduled", func(task *v1alpha1.AgentTask) { task.Spec.Replication = &v1alpha1.Replication{Peer: "west"} })
	s.reconcile()
	s.grant(1)
	s.reconcile()
	s.change(func(status *v1alpha1.AgentTaskStatus) { status.Migration = "m" })
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePaused, "NoAgent")
}
