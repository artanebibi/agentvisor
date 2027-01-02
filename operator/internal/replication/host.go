package replication

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/controller"
	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const adoptInterval = 5 * time.Second

type Tasks struct {
	Reader    client.Reader
	Writer    client.Writer
	Store     *state.Store
	Keeper    *Keeper
	Namespace string
}

func (t *Tasks) Check(ctx context.Context, source, id string, definition Definition) (string, error) {
	if definition.Namespace != t.Namespace {
		return fmt.Sprintf("agentvisor-sync only handles namespace %s", t.Namespace), nil
	}
	if err := t.Keeper.Problem(); err != nil {
		return "no cluster lease: " + err.Error(), nil
	}
	task, err := t.find(ctx, definition.Name)
	if err != nil {
		return "", err
	}
	if task != nil && (task.Status.TaskID != id || task.Status.Phase != v1alpha1.PhaseMovedAway) {
		return fmt.Sprintf("another AgentTask is already called %s", definition.Name), nil
	}
	needed := []struct{ kind, name string }{{"Secret", definition.Spec.DatabaseSecretRef.Name}}
	for _, from := range definition.Spec.EnvFrom {
		if ref := from.SecretRef; ref != nil && (ref.Optional == nil || !*ref.Optional) {
			needed = append(needed, struct{ kind, name string }{"Secret", ref.Name})
		}
		if ref := from.ConfigMapRef; ref != nil && (ref.Optional == nil || !*ref.Optional) {
			needed = append(needed, struct{ kind, name string }{"ConfigMap", ref.Name})
		}
	}
	for _, item := range needed {
		found := &metav1.PartialObjectMetadata{}
		found.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(item.kind))
		err := t.Reader.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: item.name}, found)
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("%s %s does not exist", item.kind, item.name), nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", nil
}

func (t *Tasks) Start(ctx context.Context, id string) (started, error) {
	task, err := t.adopt(ctx, id)
	if err != nil {
		return started{}, err
	}
	if task == nil {
		return started{Working: true, Message: "the task was already taken over and deleted"}, nil
	}
	message := "waiting for the operator"
	if progressing := meta.FindStatusCondition(task.Status.Conditions, controller.ConditionProgressing); progressing != nil {
		message = progressing.Message
	}
	working := task.Status.TaskID == id && (task.Status.Phase == v1alpha1.PhaseRunning || hasEnded(task))
	return started{Working: working, Message: message}, nil
}

func (t *Tasks) adopt(ctx context.Context, id string) (*v1alpha1.AgentTask, error) {
	owner, err := t.Keeper.Owner(ctx, id)
	if err != nil {
		return nil, err
	}
	if owner == nil || owner.Cluster != t.Keeper.Cluster {
		return nil, fmt.Errorf("the witness does not name cluster %s as the owner", t.Keeper.Cluster)
	}
	source, text, err := t.Store.Definition(ctx, id)
	if err != nil {
		return nil, err
	}
	if text == "" {
		return t.findByID(ctx, id)
	}
	var definition Definition
	if err := json.Unmarshal([]byte(text), &definition); err != nil {
		return nil, err
	}
	if definition.Spec.Replication == nil || definition.Namespace != t.Namespace {
		return nil, fmt.Errorf("the definition of task %s cannot be used here", id)
	}
	definition.Spec.Replication.Peer = source
	epoch := strconv.FormatInt(owner.Epoch, 10)
	annotations := map[string]string{controller.AdoptTaskAnnotation: id, controller.AdoptEpochAnnotation: epoch}

	task, err := t.find(ctx, definition.Name)
	if err != nil {
		return nil, err
	}
	if task == nil {
		task = &v1alpha1.AgentTask{
			ObjectMeta: metav1.ObjectMeta{Namespace: definition.Namespace, Name: definition.Name, Annotations: annotations},
			Spec:       definition.Spec,
		}
		log.FromContext(ctx).Info("taking over a task", "task", id, "epoch", epoch)
		return task, t.Writer.Create(ctx, task)
	}
	if task.Annotations[controller.AdoptTaskAnnotation] == id && task.Annotations[controller.AdoptEpochAnnotation] == epoch {
		return task, nil
	}
	if task.Status.TaskID != id {
		return nil, fmt.Errorf("another AgentTask is already called %s", definition.Name)
	}
	if task.Annotations == nil {
		task.Annotations = map[string]string{}
	}
	for key, value := range annotations {
		task.Annotations[key] = value
	}
	task.Spec = definition.Spec
	log.FromContext(ctx).Info("taking back a task", "task", id, "epoch", epoch)
	return task, t.Writer.Update(ctx, task)
}

func (t *Tasks) find(ctx context.Context, name string) (*v1alpha1.AgentTask, error) {
	task := &v1alpha1.AgentTask{}
	err := t.Reader.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: name}, task)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return task, err
}

func (t *Tasks) findByID(ctx context.Context, id string) (*v1alpha1.AgentTask, error) {
	tasks := &v1alpha1.AgentTaskList{}
	if err := t.Reader.List(ctx, tasks, client.InNamespace(t.Namespace)); err != nil {
		return nil, err
	}
	for i := range tasks.Items {
		if tasks.Items[i].Status.TaskID == id {
			return &tasks.Items[i], nil
		}
	}
	return nil, nil
}

func (t *Tasks) Run(ctx context.Context) error {
	tick := time.NewTicker(adoptInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		if t.Keeper.Problem() != nil {
			continue
		}
		if err := t.adoptForgotten(ctx); err != nil && ctx.Err() == nil {
			log.FromContext(ctx).Error(err, "cannot look for tasks that now belong to this cluster")
		}
	}
}

func (t *Tasks) adoptForgotten(ctx context.Context) error {
	copies, err := t.Store.Copies(ctx)
	if err != nil {
		return err
	}
	for _, found := range copies {
		owner, err := t.Keeper.Owner(ctx, found.Task)
		if err != nil {
			return err
		}
		if owner == nil || owner.Cluster != t.Keeper.Cluster {
			continue
		}
		if _, err := t.adopt(ctx, found.Task); err != nil {
			log.FromContext(ctx).Error(err, "cannot take over a task", "task", found.Task)
		}
	}
	return nil
}
