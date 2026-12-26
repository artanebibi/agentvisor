package controller

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

func observed(t *testing.T, metric prometheus.Observer) uint64 {
	t.Helper()
	result := &dto.Metric{}
	if err := metric.(prometheus.Metric).Write(result); err != nil {
		t.Fatal(err)
	}
	return result.GetHistogram().GetSampleCount()
}

func growth(metric prometheus.Collector) func() float64 {
	before := testutil.ToFloat64(metric)
	return func() float64 { return testutil.ToFloat64(metric) - before }
}

func (s *scenario) reports(state string, step, steps, replayed int64) {
	s.says(state, step)
	status, _ := s.answer()
	status.Counts = agent.Counts{Steps: steps, ToolsReplayed: replayed}
}

func TestMoveIsCountedOnce(t *testing.T) {
	moves := growth(movesTotal.WithLabelValues("MoveRequested"))
	steps, rerun, replayed := growth(stepsTotal), growth(stepsRerunTotal), growth(toolsReplayedTotal)
	handovers := observed(t, handoverDuration.WithLabelValues("MoveRequested"))
	pauses := observed(t, pauseLatency)

	s := start(t, "count-move", nil)
	s.running()
	s.reports("running", 5, 5, 0)
	s.reconcile()
	s.reconcile()
	s.requestMove("1")
	s.reconcile()
	s.reports(agent.StatePaused, 8, 8, 0)
	for range 3 {
		s.reconcile()
	}
	s.setPod(corev1.PodRunning, podRunning())
	s.reports("running", 9, 1, 2)
	s.reconcile()
	s.reconcile()

	if moves() != 1 || steps() != 9 || replayed() != 2 || rerun() != 0 {
		t.Errorf("moves %v, steps %v, replayed %v, rerun %v", moves(), steps(), replayed(), rerun())
	}
	if n := observed(t, handoverDuration.WithLabelValues("MoveRequested")) - handovers; n != 1 {
		t.Errorf("%d handovers", n)
	}
	if n := observed(t, pauseLatency) - pauses; n != 1 {
		t.Errorf("%d pauses", n)
	}
	if status := s.task().Status; status.MoveStartedAt != nil || status.MoveReason != "" {
		t.Errorf("the move is still open: %+v", status)
	}
}

func TestInterruptedStepIsCounted(t *testing.T) {
	moves, rerun := growth(movesTotal.WithLabelValues("AgentError")), growth(stepsRerunTotal)
	s := start(t, "count-crash", nil)
	s.running()
	s.crash(4)
	s.restart()
	s.setPod(corev1.PodRunning, podRunning())
	s.says("running", 4)
	s.reconcile()
	if moves() != 1 || rerun() != 1 {
		t.Errorf("moves %v, rerun %v", moves(), rerun())
	}
}

func TestStaleWritesOfAnOldPodAreCountedOnce(t *testing.T) {
	stale := growth(staleWritesTotal)
	pod := func(state corev1.ContainerState) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{TaskLabel: "x"}},
			Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: containerName, State: state}}},
		}
	}
	ended := pod(terminated(agent.ExitStale, `{"state":"stale","counts":{"stale_writes_rejected":1}}`))
	countStaleWrites.Update(t.Context(), event.UpdateEvent{ObjectOld: pod(podRunning()), ObjectNew: ended}, nil)
	countStaleWrites.Update(t.Context(), event.UpdateEvent{ObjectOld: ended, ObjectNew: ended}, nil)
	if stale() != 1 {
		t.Errorf("counted %v", stale())
	}
}

func TestTasksAreCountedByPhase(t *testing.T) {
	start(t, "count-phase", nil).running()
	registry := prometheus.NewRegistry()
	registry.MustRegister(TaskCollector{Reader: k8s})
	families, err := registry.Gather()
	if err != nil || len(families) != 1 || len(families[0].Metric) != len(phases) {
		t.Fatalf("got %v, %v", families, err)
	}
	for _, metric := range families[0].Metric {
		if metric.Label[0].GetValue() == "Running" && metric.Gauge.GetValue() >= 1 {
			return
		}
	}
	t.Fatal("the running task was not counted")
}
