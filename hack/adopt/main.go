// Command adopt hands the control planes of a KubernetesCluster that
// talos-operator v1 built over to talos-operator v2.
//
//	go run ./hack/adopt -namespace tenant -cluster prod -class talos [-apply]
//
// It checks the cluster first and refuses on anything unknown or unexpected.
// Every write then runs as a server-side dry run, so the API server can
// reject one before any lands; only with -apply are they written. Even a dry
// run POSTs the template's extensions to the image factory to learn their
// schematic ID; that is idempotent and the same call v2 makes before every
// upgrade. It writes:
//
//  1. Secrets <cluster>-talos-secrets and <cluster>-kubeconfig, copied from
//     v1's Secret <prefix><clusterId> (ADR 0021);
//  2. a TalosConfig per control plane Machine, from the class's
//     control-plane template, at the running Talos version;
//  3. the v1alpha3 labels and spec.bootstrap on each control plane Machine;
//  4. last, spec.className and the managed-by annotation that hands the
//     cluster to v2 (ADR 0016).
//
// Before the first real write and again before the handover it reads the
// cluster, class, template, control planes, and credentials again and refuses
// if anything changed. A refusal before the first real write leaves nothing
// written. A later one leaves the writes but no handover: a rerun finishes
// when they still match, and otherwise refuses and names the object that
// differs, which is then removed by hand. An object changed after its last
// read and before the handover patch is not seen: don't change the cluster
// while adopting it.
//
// Adoption starts no upgrade: it refuses when spec.osVersion names another
// version than the nodes run, or the nodes' image differs from the template.
// Workers are not adopted yet.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/talos"
)

const callTimeout = 30 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("Adoption refused or failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	namespace := flag.String("namespace", "", "namespace of the KubernetesCluster")
	cluster := flag.String("cluster", "", "name of the KubernetesCluster")
	class := flag.String("class", "", "KubernetesClusterClass of talos-operator v2 to give the cluster")
	secretPrefix := flag.String("secret-prefix", "", "v1's SECRET_PREFIX")
	apply := flag.Bool("apply", false, "write for real; without it every write is a dry run")
	flag.Parse()
	if *namespace == "" || *cluster == "" || *class == "" {
		flag.Usage()
		return fmt.Errorf("-namespace, -cluster and -class are required")
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(log)
	ctrl.SetLogger(logr.FromSlogHandler(log.Handler()))

	scheme, err := newScheme()
	if err != nil {
		return err
	}
	restConfig, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("loading kubeconfig: %w", err)
	}
	c, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}

	a := &adopter{
		client:       c,
		talos:        talos.NewClient(talos.Config{RPCTimeout: callTimeout, RetryAfter: callTimeout}),
		workload:     kubeNodes{timeout: callTimeout},
		className:    *class,
		secretPrefix: *secretPrefix,
		dryRun:       !*apply,
	}
	return a.adopt(context.Background(), client.ObjectKey{Namespace: *namespace, Name: *cluster})
}

// newScheme knows the Kubernetes, vitistack and talos types.
func newScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	adders := []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme,
		vitistackv1alpha3.AddToScheme,
		talosv1alpha3.AddToScheme,
	}
	for _, add := range adders {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	return scheme, nil
}
