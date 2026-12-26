package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

func newNode(t *testing.T, name string) func(corev1.ConditionStatus) {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k8s.Create(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	setReady := func(ready corev1.ConditionStatus) {
		t.Helper()
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}
		if err := k8s.Status().Update(t.Context(), node); err != nil {
			t.Fatal(err)
		}
	}
	setReady(corev1.ConditionTrue)
	return setReady
}

func (s *scenario) runningOn(node string) {
	s.t.Helper()
	s.reconcile()
	s.reconcile()
	binding := &corev1.Binding{Target: corev1.ObjectReference{Kind: "Node", Name: node}}
	if err := k8s.SubResource("binding").Create(s.t.Context(), s.pod(), binding); err != nil {
		s.t.Fatal(err)
	}
	s.setPod(corev1.PodRunning, podRunning())
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
}

func TestAgentOnADeadNodeIsReplacedAtOnce(t *testing.T) {
	setReady := newNode(t, "dies")
	s := start(t, "dead-node", nil)
	s.runningOn("dies")
	s.says("running", 7)
	s.reconcile()

	setReady(corev1.ConditionUnknown)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "NodeNotReady")
	s.reconcile()
	s.reconcile()
	if status := s.task().Status; status.Epoch != 2 || *status.LastCheckpointStep != 7 || !s.exists("dead-node-e2") {
		t.Fatalf("the agent was not replaced: %+v", status)
	}
	if !s.exists("dead-node-e1") {
		t.Fatal("the pod on the dead node should wait there for the node to come back")
	}

	s.setPod(corev1.PodRunning, podRunning())
	s.says("running", 8)
	s.reconcile()
	setReady(corev1.ConditionTrue)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
	if epoch := s.task().Status.Epoch; epoch != 2 {
		t.Fatalf("the returning node changed the epoch to %d", epoch)
	}
}

func TestNodeDyingDuringAPauseIsHandled(t *testing.T) {
	setReady := newNode(t, "dies-pausing")
	s := start(t, "dead-pausing", nil)
	s.runningOn("dies-pausing")
	s.requestMove("1")
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	setReady(corev1.ConditionUnknown)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "NodeNotReady")
}

func TestFinishedAgentOnADeadNodeStaysFinished(t *testing.T) {
	setReady := newNode(t, "dies-done")
	s := start(t, "dead-done", nil)
	s.runningOn("dies-done")
	s.setPod(corev1.PodSucceeded, terminated(agent.ExitFinished, ""))
	setReady(corev1.ConditionUnknown)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseSucceeded, "Finished")
}
