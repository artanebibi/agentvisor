package controller

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

func (s *scenario) edit(change func(*v1alpha1.AgentTask)) {
	s.t.Helper()
	task := s.task()
	change(task)
	if err := k8s.Update(s.t.Context(), task); err != nil {
		s.t.Fatal(err)
	}
}

func (s *scenario) requestMove(epoch string) {
	s.t.Helper()
	s.edit(func(task *v1alpha1.AgentTask) { task.Annotations = map[string]string{MoveAnnotation: epoch} })
}

func (s *scenario) says(state string, step int64) {
	task := s.task()
	status := &agent.Status{TaskID: taskID(task), Epoch: task.Status.Epoch, State: state, Step: &step}
	s.answer = func() (*agent.Status, error) { return status, nil }
}

func (s *scenario) pausing() {
	s.t.Helper()
	s.running()
	s.requestMove("1")
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
}

func (s *scenario) exists(pod string) bool {
	s.t.Helper()
	err := k8s.Get(s.t.Context(), client.ObjectKey{Namespace: "default", Name: pod}, &corev1.Pod{})
	if err != nil && !apierrors.IsNotFound(err) {
		s.t.Fatal(err)
	}
	return err == nil
}

func podRunning() corev1.ContainerState {
	return corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
}

func TestRequestedMoveContinuesInANewPod(t *testing.T) {
	s := start(t, "move", nil)
	s.pausing()

	s.says("pausing", 7)
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	if s.pauses != 1 {
		t.Fatalf("the agent was asked to pause %d times", s.pauses)
	}
	s.says(agent.StatePaused, 8)
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePaused, "AgentPaused")
	if !s.exists("move-e1") || s.exists("move-e2") {
		t.Fatal("pods changed before the epoch was raised")
	}

	s.reconcile()
	s.wantPhase(v1alpha1.PhaseResuming, "PodPending")
	status := s.task().Status
	if status.Epoch != 2 || status.PodName != "move-e2" || status.Moves != 1 || *status.LastCheckpointStep != 8 || status.MoveReason != "MoveRequested" {
		t.Fatalf("unexpected status %+v", status)
	}
	s.reconcile()
	if s.exists("move-e1") || !s.exists("move-e2") {
		t.Fatal("the old pod was not replaced by the new one")
	}

	s.setPod(corev1.PodRunning, podRunning())
	s.says(agent.StateStarting, 8)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseResuming, "AgentStarting")
	s.says("running", 9)
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")

	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
	s.requestMove("2")
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
}

func TestChangedImageMovesTheTask(t *testing.T) {
	s := start(t, "image", nil)
	s.running()
	s.edit(func(task *v1alpha1.AgentTask) { task.Spec.Image = "agent:v2" })
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	s.says(agent.StatePaused, 3)
	for range 3 {
		s.reconcile()
	}
	if image := s.pod().Spec.Containers[0].Image; image != "agent:v2" || s.task().Status.Epoch != 2 {
		t.Fatalf("epoch %d runs %s", s.task().Status.Epoch, image)
	}
}

func TestPodThatNeverStartedIsReplacedWithoutAPause(t *testing.T) {
	s := start(t, "fix-image", nil)
	s.reconcile()
	s.reconcile()
	s.setPod(corev1.PodPending, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}})
	s.edit(func(task *v1alpha1.AgentTask) { task.Spec.Image = "agent:fixed" })
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseResuming, "PodPending")
	s.reconcile()
	if s.pauses != 0 || s.exists("fix-image-e1") || s.pod().Spec.Containers[0].Image != "agent:fixed" {
		t.Fatal("the broken pod was not replaced directly")
	}
}

func TestHowTheAgentEndsWhilePausing(t *testing.T) {
	cases := []struct {
		name   string
		code   int32
		phase  v1alpha1.AgentTaskPhase
		reason string
	}{
		{"finished", 0, v1alpha1.PhaseSucceeded, "Finished"},
		{"paused", 10, v1alpha1.PhasePaused, "AgentPaused"},
		{"uncertain", 12, v1alpha1.PhaseNeedsAttention, "UncertainToolCall"},
		{"killed", 137, v1alpha1.PhaseLost, "AgentKilled"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := start(t, "pausing-"+c.name, nil)
			s.pausing()
			s.setPod(corev1.PodFailed, terminated(c.code, ""))
			s.reconcile()
			s.wantPhase(c.phase, c.reason)
		})
	}
}

func TestPodGoneWhilePausingIsLost(t *testing.T) {
	s := start(t, "pausing-gone", nil)
	s.pausing()
	if err := k8s.Delete(t.Context(), s.pod(), client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "PodGone")
}

func TestAgentThatDoesNotPauseInTimeIsLost(t *testing.T) {
	s := start(t, "pausing-slow", nil)
	s.pausing()
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
	task := s.task()
	past := metav1.NewMicroTime(time.Now().Add(-time.Duration(task.Spec.PauseDeadlineSeconds)*time.Second - 2*pauseMargin))
	task.Status.MoveStartedAt = &past
	if err := k8s.Status().Update(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "PauseTimedOut")
}

func TestPauseAnswerFromAnotherEpochIsIgnored(t *testing.T) {
	s := start(t, "pausing-other", nil)
	s.pausing()
	step := int64(99)
	other := &agent.Status{TaskID: taskID(s.task()), Epoch: 5, State: agent.StatePaused, Step: &step}
	s.answer = func() (*agent.Status, error) { return other, nil }
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePausing, "MoveRequested")
}

func TestNewPodPrefersAnotherNode(t *testing.T) {
	task := newTask("affinity")
	if newPod(task).Spec.Affinity != nil {
		t.Fatal("the first pod avoids a node")
	}
	task.Status.NodeName = "old"
	terms := newPod(task).Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	if len(terms) != 1 || terms[0].Preference.MatchFields[0].Values[0] != "old" {
		t.Fatalf("unexpected affinity %+v", terms)
	}
}
