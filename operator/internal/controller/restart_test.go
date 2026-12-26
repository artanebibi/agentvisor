package controller

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

func (s *scenario) skipDelay() {
	s.t.Helper()
	task := s.task()
	past := metav1.NewTime(time.Now().Add(-time.Second))
	task.Status.RestartAt = &past
	if err := k8s.Status().Update(s.t.Context(), task); err != nil {
		s.t.Fatal(err)
	}
}

func (s *scenario) crash(step int64) {
	s.t.Helper()
	task := s.task()
	report := fmt.Sprintf(`{"task_id":%q,"epoch":%d,"step":%d,"detail":"boom"}`, taskID(task), task.Status.Epoch, step)
	s.setPod(corev1.PodFailed, terminated(1, report))
	s.reconcile()
}

func (s *scenario) restart() {
	s.t.Helper()
	s.wantPhase(v1alpha1.PhaseLost, "AgentError")
	s.skipDelay()
	s.reconcile()
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseResuming, "PodPending")
}

func TestDisappearedPodIsReplacedAtOnce(t *testing.T) {
	s := start(t, "gone", nil)
	s.running()
	if err := k8s.Delete(t.Context(), s.pod(), client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "PodGone")
	s.reconcile()
	s.reconcile()
	status := s.task().Status
	if status.Epoch != 2 || status.RestartsWithoutProgress != 1 || !s.exists("gone-e2") {
		t.Fatalf("the pod was not replaced: %+v", status)
	}
}

func TestAgentThatKeepsCrashingFails(t *testing.T) {
	s := start(t, "loop", nil)
	s.running()
	for range maxRestarts {
		s.crash(4)
		s.restart()
	}
	s.crash(4)
	s.wantPhase(v1alpha1.PhaseFailed, "TooManyRestarts")
	task := s.task()
	if message := task.Status.Conditions[0].Message; task.Status.Epoch != 6 || !strings.Contains(message, "5 restarts") || !strings.Contains(message, "boom") {
		t.Fatalf("epoch %d, message %q", task.Status.Epoch, message)
	}
}

func TestProgressResetsTheRestartLimit(t *testing.T) {
	s := start(t, "progress", nil)
	s.running()
	for step := range int64(maxRestarts + 3) {
		s.crash(step)
		s.restart()
	}
	if restarts := s.task().Status.RestartsWithoutProgress; restarts != 1 {
		t.Fatalf("counted %d restarts without progress", restarts)
	}
}

func TestRepeatedRestartsWaitLonger(t *testing.T) {
	s := start(t, "delay", nil)
	s.running()
	step := int64(4)
	for restarts, want := range []time.Duration{0, 2, 4, 8, 16} {
		task := s.task()
		task.Status.LastCheckpointStep, task.Status.StepAtRestart = &step, &step
		task.Status.RestartsWithoutProgress = int32(restarts)
		lose(task, "AgentError", "boom")
		if wait := time.Until(task.Status.RestartAt.Time).Round(time.Second); wait != want*time.Second {
			t.Errorf("after %d restarts it waits %s", restarts, wait)
		}
	}
	s.crash(4)
	s.restart()
	s.crash(4)
	if wait := s.reconcile().RequeueAfter; wait <= 0 || wait > 2*time.Second || s.exists("delay-e3") {
		t.Fatalf("the second restart did not wait, next check in %s", wait)
	}
}

func TestCleanStopIsResumedWithoutCountingIt(t *testing.T) {
	s := start(t, "stopped", nil)
	s.running()
	s.setPod(corev1.PodFailed, terminated(10, ""))
	for range 3 {
		s.reconcile()
	}
	status := s.task().Status
	if status.Epoch != 2 || status.RestartsWithoutProgress != 0 || !s.exists("stopped-e2") {
		t.Fatalf("unexpected status %+v", status)
	}
}
