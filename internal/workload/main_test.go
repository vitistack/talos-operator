package workload

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Tests run against a real API server so eviction, PodDisruptionBudgets and
// graceful deletion behave as in a cluster. Without kubelets, evicted pods
// stay terminating until a test deletes them.
var (
	testKubeconfig []byte
	testClientset  *kubernetes.Clientset
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	env := &envtest.Environment{BinaryAssetsDirectory: envtestBinaryDir()}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" && env.BinaryAssetsDirectory == "" {
		fmt.Println("Skipping workload tests: no envtest binaries; run make setup-envtest or make test")
		return 0
	}
	if _, err := env.Start(); err != nil {
		fmt.Println("Could not start envtest:", err)
		return 1
	}
	defer func() { _ = env.Stop() }()

	user, err := env.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		fmt.Println("Could not add envtest user:", err)
		return 1
	}
	testKubeconfig, err = user.KubeConfig()
	if err != nil {
		fmt.Println("Could not build kubeconfig:", err)
		return 1
	}
	restConfig, err := clientcmd.RESTConfigFromKubeConfig(testKubeconfig)
	if err != nil {
		fmt.Println("Could not load kubeconfig:", err)
		return 1
	}
	restConfig.QPS, restConfig.Burst = 100, 200
	testClientset, err = kubernetes.NewForConfig(restConfig)
	if err != nil {
		fmt.Println("Could not build clientset:", err)
		return 1
	}
	return m.Run()
}

// envtestBinaryDir finds binaries installed by make setup-envtest when
// KUBEBUILDER_ASSETS is unset, e.g. when running from an IDE.
func envtestBinaryDir() string {
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		return ""
	}
	base := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(base)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		if e.IsDir() {
			return filepath.Join(base, e.Name())
		}
	}
	return ""
}
