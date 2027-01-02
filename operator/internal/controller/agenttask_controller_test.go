package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

type scenario struct {
	t      *testing.T
	key    client.ObjectKey
	answer func() (*agent.Status, error)
	pauses int
}

func start(t *testing.T, name string, change func(*v1alpha1.AgentTask)) *scenario {
	t.Helper()
	task := newTask(name)
	if change != nil {
		change(task)
	}
	create(t, task)
	return &scenario{t: t, key: client.ObjectKeyFromObject(task), answer: func() (*agent.Status, error) {
		return nil, errors.New("no answer")
	}}
}

func (s *scenario) reconcile() ctrl.Result {
	s.t.Helper()
	r := &AgentTaskReconciler{Client: k8s, GetAgentStatus: func(context.Context, string, int32) (*agent.Status, error) {
		return s.answer()
	}, PauseAgent: func(context.Context, string, int32, time.Duration) (*agent.Status, error) {
		s.pauses++
		return s.answer()
	}}
	result, err := r.Reconcile(s.t.Context(), ctrl.Request{NamespacedName: s.key})
	if err != nil {
		s.t.Fatal(err)
	}
	return result
}

func (s *scenario) task() *v1alpha1.AgentTask {
	s.t.Helper()
	task := &v1alpha1.AgentTask{}
	if err := k8s.Get(s.t.Context(), s.key, task); err != nil {
		s.t.Fatal(err)
	}
	return task
}

func (s *scenario) pod() *corev1.Pod {
	s.t.Helper()
	pod := &corev1.Pod{}
	if err := k8s.Get(s.t.Context(), client.ObjectKey{Namespace: "default", Name: s.task().Status.PodName}, pod); err != nil {
		s.t.Fatal(err)
	}
	return pod
}

func (s *scenario) setPod(phase corev1.PodPhase, state corev1.ContainerState) {
	s.t.Helper()
	pod := s.pod()
	pod.Status.Phase = phase
	pod.Status.PodIP = "10.0.0.1"
	pod.Status.PodIPs = []corev1.PodIP{{IP: "10.0.0.1"}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: containerName, State: state}}
	if err := k8s.Status().Update(s.t.Context(), pod); err != nil {
		s.t.Fatal(err)
	}
}

func (s *scenario) running() {
	s.t.Helper()
	s.reconcile()
	s.reconcile()
	s.setPod(corev1.PodRunning, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseRunning, "PodRunning")
}

func (s *scenario) wantPhase(phase v1alpha1.AgentTaskPhase, reason string) {
	s.t.Helper()
	task := s.task()
	condition := meta.FindStatusCondition(task.Status.Conditions, ConditionProgressing)
	if task.Status.Phase != phase || condition == nil || condition.Reason != reason {
		s.t.Fatalf("want %s (%s), got %s %+v", phase, reason, task.Status.Phase, condition)
	}
}

func terminated(code int32, message string) corev1.ContainerState {
	return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Message: message}}
}

func TestTaskKeepsTheIDItWasGiven(t *testing.T) {
	s := start(t, "given-id", nil)
	s.reconcile()
	task := s.task()
	if want := "given-id-" + string(task.UID); task.Status.TaskID != want {
		t.Fatalf("got task ID %q, want %q", task.Status.TaskID, want)
	}
	task.Status.TaskID = "from-another-cluster"
	if err := k8s.Status().Update(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	s.reconcile()
	for _, variable := range s.pod().Spec.Containers[0].Env {
		if variable.Name == "AGENTVISOR_TASK_ID" && variable.Value != "from-another-cluster" {
			t.Fatalf("the pod got task ID %q", variable.Value)
		}
	}
}

func TestPodIsCreatedOnceWithItsSettings(t *testing.T) {
	s := start(t, "create", func(task *v1alpha1.AgentTask) {
		task.Spec.Input = &runtime.RawExtension{Raw: []byte(`{"note":"$(HOME)"}`)}
		task.Spec.NodeSelector = map[string]string{"pool": "agents"}
		task.Spec.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "api-keys"},
		}}}
	})
	for range 4 {
		s.reconcile()
	}
	task, pod := s.task(), s.pod()
	if task.Status.Epoch != 1 || task.Status.PodName != "create-e1" || !metav1.IsControlledBy(pod, task) {
		t.Fatalf("unexpected status %+v", task.Status)
	}
	env := map[string]string{}
	for _, variable := range pod.Spec.Containers[0].Env {
		env[variable.Name] = variable.Value
		if variable.Name == "DATABASE_URL" {
			env[variable.Name] = variable.ValueFrom.SecretKeyRef.Name + "/" + variable.ValueFrom.SecretKeyRef.Key
		}
	}
	want := map[string]string{
		"AGENTVISOR_TASK_ID":                  "create-" + string(task.UID),
		"AGENTVISOR_EPOCH":                    "1",
		"AGENTVISOR_INPUT":                    `{"note":"$$(HOME)"}`,
		"AGENTVISOR_CONTROL_PORT":             "8090",
		"AGENTVISOR_SIGTERM_DEADLINE_SECONDS": "60",
		"DATABASE_URL":                        "db/uri",
	}
	if fmt.Sprint(env) != fmt.Sprint(want) {
		t.Fatalf("got env %v, want %v", env, want)
	}
	spec := pod.Spec
	if from := spec.Containers[0].EnvFrom; len(from) != 1 || from[0].SecretRef.Name != "api-keys" {
		t.Fatalf("unexpected envFrom %+v", from)
	}
	if spec.RestartPolicy != corev1.RestartPolicyNever || spec.NodeSelector["pool"] != "agents" || *spec.TerminationGracePeriodSeconds != 70 {
		t.Fatalf("unexpected pod spec %+v", spec)
	}
}

func TestStepIsFollowedWhileRunning(t *testing.T) {
	s := start(t, "steps", nil)
	s.running()
	id := taskID(s.task())
	step := int64(7)
	s.answer = func() (*agent.Status, error) { return &agent.Status{TaskID: id, Epoch: 1, Step: &step}, nil }
	if s.reconcile().RequeueAfter == 0 || *s.task().Status.LastCheckpointStep != 7 {
		t.Fatal("the step was not recorded, or following stopped")
	}

	other := int64(99)
	s.answer = func() (*agent.Status, error) { return &agent.Status{TaskID: "other", Epoch: 1, Step: &other}, nil }
	s.reconcile()
	s.answer = func() (*agent.Status, error) { return nil, errors.New("no answer") }
	s.reconcile()
	if *s.task().Status.LastCheckpointStep != 7 {
		t.Fatal("the step changed without a valid answer")
	}
}

func TestExitCodesBecomePhases(t *testing.T) {
	cases := []struct {
		name    string
		code    int32
		phase   v1alpha1.AgentTaskPhase
		reason  string
		message string
	}{
		{"finished", 0, v1alpha1.PhaseSucceeded, "Finished", "finished"},
		{"paused", 10, v1alpha1.PhasePaused, "AgentPaused", "saved its progress"},
		{"stale", 11, v1alpha1.PhaseLost, "OwnershipRefused", "the detail"},
		{"uncertain", 12, v1alpha1.PhaseNeedsAttention, "UncertainToolCall", "the detail"},
		{"error", 1, v1alpha1.PhaseLost, "AgentError", "the detail"},
		{"killed", 137, v1alpha1.PhaseLost, "AgentKilled", "137"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := start(t, "exit-"+c.name, nil)
			s.running()
			phase := corev1.PodFailed
			if c.code == 0 {
				phase = corev1.PodSucceeded
			}
			report := fmt.Sprintf(`{"task_id":%q,"epoch":1,"state":"x","step":12,"detail":"the detail"}`, taskID(s.task()))
			s.setPod(phase, terminated(c.code, report))
			ended := c.phase == v1alpha1.PhaseSucceeded || c.phase == v1alpha1.PhaseNeedsAttention
			if (s.reconcile().RequeueAfter == 0) != ended {
				t.Fatal("polling must stop only when the task has ended")
			}
			s.wantPhase(c.phase, c.reason)
			task := s.task()
			if message := task.Status.Conditions[0].Message; !strings.Contains(message, c.message) {
				t.Fatalf("message %q does not mention %q", message, c.message)
			}
			if (task.Status.Conditions[0].Status == metav1.ConditionFalse) != ended || *task.Status.LastCheckpointStep != 12 {
				t.Fatalf("unexpected status %+v", task.Status)
			}
		})
	}
}

func TestCrashBeforeTheSDKStartsShowsTheLogs(t *testing.T) {
	s := start(t, "crash", nil)
	s.running()
	s.setPod(corev1.PodFailed, terminated(1, "KeyError: 'source'\n"))
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseLost, "AgentError")
	if message := s.task().Status.Conditions[0].Message; message != "exit code 1: KeyError: 'source'" {
		t.Fatal(message)
	}
}

func TestPodThatCannotStartIsExplained(t *testing.T) {
	s := start(t, "pull", nil)
	s.reconcile()
	s.reconcile()
	s.setPod(corev1.PodPending, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "no such image"}})
	s.reconcile()
	s.wantPhase(v1alpha1.PhasePending, "ImagePullBackOff")
}

func TestForeignPodIsNotAdopted(t *testing.T) {
	foreign := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "taken-e1", Namespace: "default"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "x", Image: "x"}}},
	}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	s := start(t, "taken", nil)
	s.reconcile()
	s.reconcile()
	s.wantPhase(v1alpha1.PhaseFailed, "PodNameTaken")
}

func TestDeletedTaskIsIgnored(t *testing.T) {
	s := &scenario{t: t, key: client.ObjectKey{Namespace: "default", Name: "never-existed"}}
	if s.reconcile().RequeueAfter != 0 {
		t.Fatal("a missing task was requeued")
	}
}
