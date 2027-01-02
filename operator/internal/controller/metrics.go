package controller

import (
	"context"
	"encoding/json"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

var (
	seconds = []float64{0.5, 1, 1.5, 2, 2.5, 3, 4, 5, 7.5, 10, 15, 30, 60, 120, 300}

	movesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "agentvisor_moves_total", Help: "Times a task was given to a new pod.",
	}, []string{"reason"})
	handoverDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "agentvisor_handover_duration_seconds", Buckets: seconds,
		Help: "Time from noticing that a task must move until the new agent works on it.",
	}, []string{"reason"})
	pauseLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "agentvisor_pause_latency_seconds", Buckets: seconds,
		Help: "Time from asking an agent to pause until it has paused.",
	})
	stepsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_steps_total", Help: "Steps finished by agents.",
	})
	stepsRerunTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_steps_rerun_total", Help: "Steps a new agent may have run again because the previous one stopped without finishing cleanly.",
	})
	toolsReplayedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_tool_replayed_total", Help: "Tool calls answered from the journal instead of being repeated.",
	})
	staleWritesTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_stale_writes_rejected_total", Help: "Database writes refused because the agent was no longer the owner.",
	})

	moveReasons = []string{
		"MoveRequested", "ImageChanged", "Migration", "AgentStopped", "PodGone", "PodStopped",
		"NodeNotReady", "PauseTimedOut", "OwnershipRefused", "AgentKilled", "AgentError",
	}
	phases = []v1alpha1.AgentTaskPhase{
		v1alpha1.PhasePending, v1alpha1.PhaseRunning, v1alpha1.PhasePausing, v1alpha1.PhasePaused, v1alpha1.PhaseLost,
		v1alpha1.PhaseResuming, v1alpha1.PhaseSucceeded, v1alpha1.PhaseFailed, v1alpha1.PhaseNeedsAttention,
		v1alpha1.PhaseMovedAway,
	}
	tasksDescription = prometheus.NewDesc("agentvisor_tasks", "Tasks in each phase.", []string{"phase"}, nil)
)

func init() {
	for _, reason := range moveReasons {
		movesTotal.WithLabelValues(reason)
		handoverDuration.WithLabelValues(reason)
	}
	metrics.Registry.MustRegister(
		movesTotal, handoverDuration, pauseLatency, stepsTotal, stepsRerunTotal, toolsReplayedTotal, staleWritesTotal,
	)
}

func countChange(before, after *v1alpha1.AgentTaskStatus) {
	if after.Epoch > before.Epoch {
		if before.Epoch > 0 {
			movesTotal.WithLabelValues(after.MoveReason).Inc()
		}
		return
	}
	stepsTotal.Add(float64(max(0, after.Counts.Steps-before.Counts.Steps)))
	toolsReplayedTotal.Add(float64(max(0, after.Counts.ToolsReplayed-before.Counts.ToolsReplayed)))
	if before.MoveStartedAt == nil {
		return
	}
	took := time.Since(before.MoveStartedAt.Time).Seconds()
	switch {
	case before.Phase == v1alpha1.PhasePausing && after.Phase == v1alpha1.PhasePaused:
		pauseLatency.Observe(took)
	case before.Phase == v1alpha1.PhaseResuming && (after.Phase == v1alpha1.PhaseRunning || after.Phase == v1alpha1.PhaseSucceeded):
		handoverDuration.WithLabelValues(before.MoveReason).Observe(took)
		if before.StepInterrupted {
			stepsRerunTotal.Inc()
		}
	}
}

var countStaleWrites = handler.Funcs{
	UpdateFunc: func(_ context.Context, change event.UpdateEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		before, wasPod := change.ObjectOld.(*corev1.Pod)
		after, isPod := change.ObjectNew.(*corev1.Pod)
		if !wasPod || !isPod || after.Labels[TaskLabel] == "" || endedContainer(before) != nil {
			return
		}
		ended, report := endedContainer(after), &agent.Status{}
		if ended != nil && json.Unmarshal([]byte(ended.Message), report) == nil {
			staleWritesTotal.Add(float64(max(0, report.Counts.StaleWritesRejected)))
		}
	},
}

func endedContainer(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	for _, container := range pod.Status.ContainerStatuses {
		if container.Name == containerName {
			return container.State.Terminated
		}
	}
	return nil
}

type TaskCollector struct {
	Reader client.Reader
}

func (c TaskCollector) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- tasksDescription
}

func (c TaskCollector) Collect(results chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tasks := &v1alpha1.AgentTaskList{}
	if err := c.Reader.List(ctx, tasks); err != nil {
		log.Log.Error(err, "cannot count the tasks")
		return
	}
	counts := map[v1alpha1.AgentTaskPhase]int{}
	for _, task := range tasks.Items {
		counts[task.Status.Phase]++
	}
	for _, phase := range phases {
		results <- prometheus.MustNewConstMetric(tasksDescription, prometheus.GaugeValue, float64(counts[phase]), string(phase))
	}
}

func RegisterTaskMetrics(mgr ctrl.Manager) error {
	return metrics.Registry.Register(TaskCollector{Reader: mgr.GetClient()})
}
