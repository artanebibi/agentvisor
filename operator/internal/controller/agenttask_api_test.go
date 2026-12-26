package controller

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

func newTask(name string) *v1alpha1.AgentTask {
	return &v1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1alpha1.AgentTaskSpec{
			Image:             "agent:dev",
			DatabaseSecretRef: v1alpha1.SecretKeyRef{Name: "db"},
		},
	}
}

func create(t *testing.T, task *v1alpha1.AgentTask) *v1alpha1.AgentTask {
	t.Helper()
	if err := k8s.Create(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	stored := &v1alpha1.AgentTask{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(task), stored); err != nil {
		t.Fatal(err)
	}
	return stored
}

func wantRefused(t *testing.T, err error, reason string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), reason) {
		t.Fatalf("want an error containing %q, got %v", reason, err)
	}
}

func TestDefaultsAreFilledIn(t *testing.T) {
	spec := create(t, newTask("defaults")).Spec
	if spec.ControlPort != 8090 || spec.PauseDeadlineSeconds != 60 || spec.DatabaseSecretRef.Key != "uri" {
		t.Fatalf("wrong defaults: %+v", spec)
	}
}

func TestInputIsKeptAsWritten(t *testing.T) {
	task := newTask("input")
	task.Spec.Input = &runtime.RawExtension{Raw: []byte(`{"batches":40,"nested":{"list":[1,"two",null]}}`)}
	var got, want any
	if err := json.Unmarshal(create(t, task).Spec.Input.Raw, &got); err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(task.Spec.Input.Raw, &want)
	a, _ := json.Marshal(got)
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Fatalf("got %s, want %s", a, b)
	}
}

func TestInvalidTasksAreRefused(t *testing.T) {
	cases := map[string]struct {
		change func(*v1alpha1.AgentTask)
		reason string
	}{
		"no-image":       {func(a *v1alpha1.AgentTask) { a.Spec.Image = "" }, "spec.image"},
		"no-database":    {func(a *v1alpha1.AgentTask) { a.Spec.DatabaseSecretRef.Name = "" }, "spec.databaseSecretRef.name"},
		"bad-port":       {func(a *v1alpha1.AgentTask) { a.Spec.ControlPort = 80 }, "spec.controlPort"},
		"bad-deadline":   {func(a *v1alpha1.AgentTask) { a.Spec.PauseDeadlineSeconds = -1 }, "spec.pauseDeadlineSeconds"},
		"input-not-json": {func(a *v1alpha1.AgentTask) { a.Spec.Input = &runtime.RawExtension{Raw: []byte(`"text"`)} }, "spec.input"},
		"long-name":      {func(a *v1alpha1.AgentTask) { a.Name = strings.Repeat("a", 51) }, "at most 50 characters"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			task := newTask(name)
			c.change(task)
			wantRefused(t, k8s.Create(t.Context(), task), c.reason)
		})
	}
}

func TestDatabaseCannotBeChangedButImageCan(t *testing.T) {
	task := create(t, newTask("immutable"))
	task.Spec.Image = "agent:v2"
	if err := k8s.Update(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	task.Spec.DatabaseSecretRef.Name = "other"
	wantRefused(t, k8s.Update(t.Context(), task), "cannot be changed")
}

func TestStatusIsSeparateFromSpec(t *testing.T) {
	task := create(t, newTask("status"))
	step := int64(17)
	task.Status = v1alpha1.AgentTaskStatus{Phase: v1alpha1.PhaseRunning, Epoch: 1, LastCheckpointStep: &step}
	task.Spec.Image = "ignored:here"
	if err := k8s.Status().Update(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	stored := &v1alpha1.AgentTask{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(task), stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != v1alpha1.PhaseRunning || *stored.Status.LastCheckpointStep != 17 || stored.Spec.Image != "agent:dev" {
		t.Fatalf("unexpected task: %+v", stored)
	}
	stored.Status.Phase = "Sleeping"
	wantRefused(t, k8s.Status().Update(t.Context(), stored), "status.phase")
}

func TestSampleIsValid(t *testing.T) {
	data, err := os.ReadFile("../../config/samples/pipeline.yaml")
	if err != nil {
		t.Fatal(err)
	}
	task := &v1alpha1.AgentTask{}
	if err := yaml.UnmarshalStrict(data, task); err != nil {
		t.Fatal(err)
	}
	task.Namespace = "default"
	create(t, task)
}
