// Package workload implements the controller's WorkloadClient against a
// workload cluster's Kubernetes API. It is stateless: the kubeconfig comes
// with every call.
package workload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/kubectl/pkg/drain"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

// CordonedByAnnotation marks the Nodes that Drain cordoned. Its value is
// Config.CordonedBy.
const CordonedByAnnotation = "vitistack.io/cordoned-by"

// Config holds the operator-wide settings for talking to workload clusters.
type Config struct {
	// Timeout bounds every call.
	Timeout time.Duration
	// RetryAfter is how long to wait before trying an unreachable API again.
	RetryAfter time.Duration
	// CordonedBy is the value of CordonedByAnnotation, the operator's name.
	CordonedBy string
}

// Client drains and uncordons Nodes. It is safe for concurrent use.
type Client struct {
	cfg Config
}

// NewClient returns a Client using cfg.
func NewClient(cfg Config) *Client {
	return &Client{cfg: cfg}
}

// Drain implements vitistack.WorkloadClient. Each call cordons the node if
// needed and asks once to evict every pod kubectl drain would evict, with the
// filters talosctl uses: DaemonSet and mirror pods stay, pods with emptyDir
// or without a controller go. Evictions a PodDisruptionBudget refuses are
// asked for again on the next call.
func (c *Client) Drain(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	cs, err := clientset(kubeconfig)
	if err != nil {
		return false, err
	}

	node, err := cs.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return false, c.mapError(err, "getting node "+nodeName)
	}
	// A node someone else cordoned stays unmarked, so Uncordon leaves it cordoned.
	if !node.Spec.Unschedulable {
		if err := patchNode(ctx, cs, nodeName, true, &c.cfg.CordonedBy); err != nil {
			return false, c.mapError(err, "cordoning node "+nodeName)
		}
	}

	helper := &drain.Helper{
		Ctx:                 ctx,
		Client:              cs,
		Force:               true,
		IgnoreAllDaemonSets: true,
		DeleteEmptyDirData:  true,
		GracePeriodSeconds:  -1,
		Out:                 io.Discard,
		ErrOut:              io.Discard,
	}
	list, errs := helper.GetPodsForDeletion(nodeName)
	if len(errs) > 0 {
		return false, c.mapError(errors.Join(errs...), "listing pods on node "+nodeName)
	}
	pods := list.Pods()
	for _, pod := range pods {
		err := evict(ctx, cs, pod.Namespace, pod.Name)
		if err == nil || apierrors.IsNotFound(err) || apierrors.IsTooManyRequests(err) {
			continue
		}
		return false, c.mapError(err, fmt.Sprintf("evicting pod %s/%s from node %s", pod.Namespace, pod.Name, nodeName))
	}
	return len(pods) == 0, nil
}

// Uncordon implements vitistack.WorkloadClient. A missing node has nothing
// to uncordon.
func (c *Client) Uncordon(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	cs, err := clientset(kubeconfig)
	if err != nil {
		return false, err
	}

	node, err := cs.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, c.mapError(err, "getting node "+nodeName)
	}
	if node.Annotations[CordonedByAnnotation] != c.cfg.CordonedBy {
		return false, nil
	}
	if err := patchNode(ctx, cs, nodeName, false, nil); err != nil {
		return false, c.mapError(err, "uncordoning node "+nodeName)
	}
	return true, nil
}

func clientset(kubeconfig []byte) (*kubernetes.Clientset, error) {
	restConfig, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		return nil, &vitistack.RejectedError{Message: "Workload cluster kubeconfig is invalid", Err: err}
	}
	cs, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, &vitistack.RejectedError{Message: "Workload cluster kubeconfig is invalid", Err: err}
	}
	return cs, nil
}

// evict asks once to evict a pod. client-go would otherwise wait and retry a
// refusal by a PodDisruptionBudget, which the next Drain call does instead.
func evict(ctx context.Context, cs *kubernetes.Clientset, namespace, name string) error {
	return cs.PolicyV1().RESTClient().Post().
		AbsPath("/api/v1").
		Namespace(namespace).
		Resource("pods").
		Name(name).
		SubResource("eviction").
		MaxRetries(0).
		Body(&policyv1.Eviction{Name: name, Namespace: namespace}).
		Do(ctx).
		Error()
}

// patchNode sets the node's unschedulable flag and the cordon marker in one
// write; a nil marker removes it.
func patchNode(ctx context.Context, cs kubernetes.Interface, nodeName string, unschedulable bool, marker *string) error {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": map[string]*string{CordonedByAnnotation: marker}},
		"spec":     map[string]any{"unschedulable": unschedulable},
	})
	if err != nil {
		return err
	}
	_, err = cs.CoreV1().Nodes().Patch(ctx, nodeName, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

// mapError turns a Kubernetes API error into the controller's error
// vocabulary. what describes the operation.
func (c *Client) mapError(err error, what string) error {
	wrapped := fmt.Errorf("%s: %w", what, err)
	if _, ok := errors.AsType[net.Error](err); ok ||
		apierrors.IsServiceUnavailable(err) || apierrors.IsServerTimeout(err) || apierrors.IsTimeout(err) || apierrors.IsTooManyRequests(err) {
		return &vitistack.RetryError{Message: "Workload cluster API is unreachable", RetryAfter: c.cfg.RetryAfter, Err: wrapped}
	}
	if apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err) {
		return &vitistack.RejectedError{Message: "Workload cluster API rejected the credentials", Err: wrapped}
	}
	return wrapped
}
