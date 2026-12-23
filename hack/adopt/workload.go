package main

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// kubeNodes reads Nodes of a workload cluster.
type kubeNodes struct {
	timeout time.Duration
}

// NodeExists implements workloadNodes.
func (k kubeNodes) NodeExists(ctx context.Context, kubeconfig []byte, name string) (bool, error) {
	restConfig, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		return false, fmt.Errorf("loading workload kubeconfig: %w", err)
	}
	restConfig.Timeout = k.timeout
	cs, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return false, fmt.Errorf("creating workload client: %w", err)
	}
	_, err = cs.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("getting workload node %s: %w", name, err)
	}
	return true, nil
}
