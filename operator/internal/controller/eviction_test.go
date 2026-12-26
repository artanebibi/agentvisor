package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

func evict(t *testing.T, name string, dryRun ...string) error {
	t.Helper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}
	return k8s.SubResource("eviction").Create(t.Context(), pod, &policyv1.Eviction{
		DeleteOptions: &metav1.DeleteOptions{DryRun: dryRun},
	})
}

func wantTryAgain(t *testing.T, err error) {
	t.Helper()
	if !apierrors.IsTooManyRequests(err) {
		t.Fatalf("want 429, got %v", err)
	}
	wantRefused(t, err, "agentvisor is moving task")
}

func wantEvicted(t *testing.T, s *scenario, name string) {
	t.Helper()
	if err := evict(t, name); err != nil {
		t.Fatal(err)
	}
	if s.exists(name) {
		t.Fatalf("%s is still there", name)
	}
}

func TestEvictionMovesTheTask(t *testing.T) {
	s := start(t, "evict", nil)
	s.running()

	wantTryAgain(t, evict(t, "evict-e1", metav1.DryRunAll))
	if _, asked := s.task().Annotations[MoveAnnotation]; asked {
		t.Fatal("a dry run requested a move")
	}
	wantTryAgain(t, evict(t, "evict-e1"))
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	wantTryAgain(t, evict(t, "evict-e1"))

	s.says(agent.StatePaused, 5)
	for range 3 {
		s.reconcile()
	}
	if err := evict(t, "evict-e1"); !apierrors.IsNotFound(err) {
		t.Fatalf("want the old pod to be gone, got %v", err)
	}
	s.setPod(corev1.PodRunning, podRunning())
	s.says("running", 6)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
	wantTryAgain(t, evict(t, "evict-e2"))
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
}

func TestPausedAgentCanBeEvicted(t *testing.T) {
	s := start(t, "evict-paused", nil)
	s.pausing()
	s.says(agent.StatePaused, 5)
	s.reconcile()
	wantEvicted(t, s, "evict-paused-e1")
}

func TestOldPodCanBeEvictedAfterAMove(t *testing.T) {
	s := start(t, "evict-old", nil)
	s.pausing()
	s.says(agent.StatePaused, 5)
	s.reconcile()
	s.reconcile()
	wantEvicted(t, s, "evict-old-e1")
}

func TestStoppedAgentCanBeEvicted(t *testing.T) {
	s := start(t, "evict-done", nil)
	s.running()
	s.setPod(corev1.PodSucceeded, terminated(0, ""))
	wantEvicted(t, s, "evict-done-e1")
}

func TestOtherPodsCanBeEvicted(t *testing.T) {
	s := &scenario{t: t}
	for _, name := range []string{"web-e1", "web"} {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "x", Image: "x"}}},
		}
		if err := k8s.Create(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
		wantEvicted(t, s, name)
	}
}

func TestPodOfADeletedTaskCanBeEvicted(t *testing.T) {
	s := start(t, "evict-orphan", nil)
	s.running()
	if err := k8s.Delete(t.Context(), s.task(), client.PropagationPolicy(metav1.DeletePropagationOrphan)); err != nil {
		t.Fatal(err)
	}
	wantEvicted(t, s, "evict-orphan-e1")
}
