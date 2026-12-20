package talos

import (
	"context"
	"errors"
	"testing"
	"time"

	logr "github.com/go-logr/logr"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

const (
	testNamespace = "tenant-a"
	testConfig    = "c1-workers-x7k2p"
	testCluster   = "c1"
	testMAC       = "52:54:00:12:34:56"

	testKubernetesVersion = "1.33.2"
	testOSVersion         = "v1.14.2"
	testPlatform          = "nocloud"
	testImage             = "factory.example/nocloud-installer/abc123:v1.14.2"
)

var errBoom = errors.New("boom")

// fakeBuilder is a ConfigBuilder that answers with its fields and records
// what it was asked.
type fakeBuilder struct {
	schematicID  string
	schematicErr error
	rendered     MachineConfig
	renderErr    error

	factory    string
	extensions []string
	bundle     []byte
	intent     *MachineIntent
}

func (f *fakeBuilder) SchematicID(_ context.Context, factory string, extensions []string) (string, error) {
	f.factory, f.extensions = factory, extensions
	return f.schematicID, f.schematicErr
}

func (f *fakeBuilder) Render(secretsBundle []byte, intent MachineIntent) (MachineConfig, error) {
	f.bundle, f.intent = secretsBundle, &intent
	return f.rendered, f.renderErr
}

func newFakeBuilder() *fakeBuilder {
	return &fakeBuilder{schematicID: "abc123", rendered: MachineConfig{Data: []byte("rendered"), Contract: "v1.14"}}
}

func testCtx(t *testing.T) context.Context {
	return logr.NewContext(t.Context(), logr.Discard())
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, vitistackv1alpha1.AddToScheme, vitistackv1alpha3.AddToScheme, talosv1alpha3.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

func TestReconcile(t *testing.T) {
	t.Parallel()
	statusConflict := interceptor.Funcs{SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
		return apierrors.NewConflict(schema.GroupResource{Resource: "talosconfigs"}, testConfig, errBoom)
	}}
	secretApplyFails := interceptor.Funcs{Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
		return errBoom
	}}
	noHardware := machine()
	noHardware.Status.Hardware = nil
	noEndpoint := kubernetesCluster()
	noEndpoint.Status.Endpoint = nil
	noParameters := clusterClass()
	noParameters.Spec.ClusterProvider.ParametersRef = nil
	noAddress := networkConfiguration()
	noAddress.Status.NetworkInterfaces[1].IPv4Addresses = nil
	otherMAC := networkConfiguration()
	otherMAC.Status.NetworkInterfaces = otherMAC.Status.NetworkInterfaces[:1]
	outsideSubnet := networkConfiguration()
	outsideSubnet.Status.NetworkInterfaces[1].IPv4Addresses = []string{"10.0.1.21"}
	noBundleKey := clusterSecrets()
	delete(noBundleKey.Data, "secrets.yaml")
	controlPlane := talosConfig()
	controlPlane.Spec.Role = talosv1alpha3.RoleControlPlane
	deleting := talosConfig()
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	deleting.Finalizers = []string{"test"}
	unowned := talosConfig()
	unowned.OwnerReferences = nil
	ownedBySet := talosConfig()
	ownedBySet.OwnerReferences[0].Kind = "MachineSet"
	noDisks := machine()
	noDisks.Status.Hardware.Disks = nil
	noHost := kubernetesCluster()
	noHost.Status.Endpoint.Host = ""
	otherKindParameters := clusterClass()
	otherKindParameters.Spec.ClusterProvider.ParametersRef.Kind = "TalosConfigTemplate"
	otherGroupParameters := clusterClass()
	otherGroupParameters.Spec.ClusterProvider.ParametersRef.Group = "other.example"
	staleOwner := talosConfig()
	staleOwner.OwnerReferences[0].UID = "old-m-uid"
	noDiskPath := machine()
	noDiskPath.Status.Hardware.Disks = []vitistackv1alpha3.HardwareDisk{{Path: ""}}
	noPort := kubernetesCluster()
	noPort.Status.Endpoint.Port = 0
	twoLinks := talosConfig()
	twoLinks.Spec.Template.Network.Links = append(twoLinks.Spec.Template.Network.Links, talosv1alpha3.Link{Alias: "net1", Select: talosv1alpha3.LinkSelector{MAC: "primary"}})

	for _, tc := range []reconcileCase{
		{name: "renders a worker", config: talosConfig(), objs: inputs(),
			wantRendered: true, wantReady: metav1.ConditionTrue, wantReadyReason: reasonDataWritten, wantAccepted: metav1.ConditionTrue, wantAcceptReason: reasonAccepted},
		{name: "renders again when the data Secret is gone", config: rendered(talosConfig(), metav1.ConditionTrue), objs: inputs(),
			wantRendered: true, wantReady: metav1.ConditionTrue, wantReadyReason: reasonDataWritten, wantAccepted: metav1.ConditionTrue, wantAcceptReason: reasonAccepted},
		{name: "renders again when the generation changed", config: func() *talosv1alpha3.TalosConfig {
			c := rendered(talosConfig(), metav1.ConditionTrue)
			c.Status.ObservedGeneration = 1
			return c
		}(), objs: append(inputs(), bootstrapSecret()),
			wantRendered: true, wantReady: metav1.ConditionTrue, wantReadyReason: reasonDataWritten, wantAccepted: metav1.ConditionTrue, wantAcceptReason: reasonAccepted},
		{name: "rendered at this generation", config: rendered(talosConfig(), metav1.ConditionTrue), objs: append(inputs(), bootstrapSecret())},
		{name: "rejected at this generation", config: rendered(talosConfig(), metav1.ConditionFalse), objs: inputs()},
		{name: "control plane is not rendered yet", config: controlPlane, objs: inputs()},
		{name: "deleting", config: deleting, objs: inputs()},

		{name: "waits for an owning Machine", config: unowned, objs: inputs(),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for a Machine as controller", config: ownedBySet, objs: inputs(),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for the Machine", config: talosConfig(), objs: without(inputs(), machine()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for the Machine's hardware", config: talosConfig(), objs: replace(inputs(), noHardware),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for the Machine's disks", config: talosConfig(), objs: replace(inputs(), noDisks),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits while the owning Machine is a newer one of the same name", config: staleOwner, objs: inputs(),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for the Machine's install disk path", config: talosConfig(), objs: replace(inputs(), noDiskPath),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForMachine},
		{name: "waits for the API endpoint port", config: talosConfig(), objs: replace(inputs(), noPort),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForCluster},
		{name: "waits for the KubernetesCluster", config: talosConfig(), objs: without(inputs(), kubernetesCluster()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForCluster},
		{name: "waits for the API endpoint", config: talosConfig(), objs: replace(inputs(), noEndpoint),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForCluster},
		{name: "waits for the API endpoint host", config: talosConfig(), objs: replace(inputs(), noHost),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForCluster},
		{name: "waits for the class", config: talosConfig(), objs: without(inputs(), clusterClass()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForClusterConfig},
		{name: "waits for the class to name a TalosClusterConfig", config: talosConfig(), objs: replace(inputs(), noParameters),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForClusterConfig},
		{name: "waits while the class names another kind", config: talosConfig(), objs: replace(inputs(), otherKindParameters),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForClusterConfig},
		{name: "waits while the class names another group", config: talosConfig(), objs: replace(inputs(), otherGroupParameters),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForClusterConfig},
		{name: "waits for the TalosClusterConfig", config: talosConfig(), objs: without(inputs(), clusterConfig()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForClusterConfig},
		{name: "waits for the NetworkConfiguration", config: talosConfig(), objs: without(inputs(), networkConfiguration()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForAddress},
		{name: "waits for the primary interface's address", config: talosConfig(), objs: replace(inputs(), noAddress),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForAddress},
		{name: "waits for the primary interface in the NetworkConfiguration", config: talosConfig(), objs: replace(inputs(), otherMAC),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForAddress},
		{name: "waits for the cluster's secrets", config: talosConfig(), objs: without(inputs(), clusterSecrets()),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForSecrets},
		{name: "waits for the secrets bundle", config: talosConfig(), objs: replace(inputs(), noBundleKey),
			wantResult: ctrl.Result{RequeueAfter: 15 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonWaitingForSecrets},

		{name: "address outside its subnet", config: talosConfig(), objs: replace(inputs(), outsideSubnet),
			wantErr: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonTransientError},
		{name: "two links are rejected", config: twoLinks, objs: inputs(),
			wantErr: true, wantTerminal: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonNotAccepted, wantAccepted: metav1.ConditionFalse, wantAcceptReason: reasonInvalidConfig},
		{name: "image factory unavailable", config: talosConfig(), objs: inputs(),
			builder: func(f *fakeBuilder) {
				f.schematicErr = &outcome.RetryError{Message: "Image factory is unavailable", RetryAfter: 7 * time.Second}
			},
			wantResult: ctrl.Result{RequeueAfter: 7 * time.Second}, wantReady: metav1.ConditionFalse, wantReadyReason: reasonImageFactoryUnavailable},
		{name: "image factory refuses the extensions", config: talosConfig(), objs: inputs(),
			builder: func(f *fakeBuilder) {
				f.schematicErr = &outcome.RejectedError{Message: "Image factory refused the extensions"}
			},
			wantErr: true, wantTerminal: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonNotAccepted, wantAccepted: metav1.ConditionFalse, wantAcceptReason: reasonInvalidConfig},
		{name: "unsupported OS version", config: talosConfig(), objs: inputs(),
			builder: func(f *fakeBuilder) {
				f.renderErr = &outcome.RejectedError{Message: "Talos v1.15.0 is not supported", Err: ErrUnsupportedVersion}
			},
			wantRendered: true, wantErr: true, wantTerminal: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonNotAccepted, wantAccepted: metav1.ConditionFalse, wantAcceptReason: reasonUnsupportedVersion},
		{name: "invalid patch", config: talosConfig(), objs: inputs(),
			builder: func(f *fakeBuilder) {
				f.renderErr = &outcome.RejectedError{Message: "Talos config patch does not apply", Err: ErrInvalidConfig}
			},
			wantRendered: true, wantErr: true, wantTerminal: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonNotAccepted, wantAccepted: metav1.ConditionFalse, wantAcceptReason: reasonInvalidConfig},
		{name: "render error", config: talosConfig(), objs: inputs(),
			builder:      func(f *fakeBuilder) { f.renderErr = errBoom },
			wantRendered: true, wantErr: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonTransientError},
		{name: "data Secret write fails", config: talosConfig(), objs: inputs(), funcs: secretApplyFails,
			wantRendered: true, wantErr: true, wantReady: metav1.ConditionFalse, wantReadyReason: reasonTransientError},
		{name: "status conflict", config: talosConfig(), objs: inputs(), funcs: statusConflict,
			wantRendered: true, wantResult: ctrl.Result{RequeueAfter: time.Second}},
	} {
		t.Run(tc.name, tc.run)
	}
}

// reconcileCase is one pass of TestReconcile: the TalosConfig, the other
// objects, and what the pass must do.
type reconcileCase struct {
	name    string
	config  *talosv1alpha3.TalosConfig
	objs    []client.Object
	funcs   interceptor.Funcs
	builder func(*fakeBuilder)

	wantResult       ctrl.Result
	wantErr          bool
	wantTerminal     bool
	wantRendered     bool
	wantReady        metav1.ConditionStatus
	wantReadyReason  string
	wantAccepted     metav1.ConditionStatus
	wantAcceptReason string
}

func (tc reconcileCase) run(t *testing.T) {
	t.Parallel()
	builder := newFakeBuilder()
	if tc.builder != nil {
		tc.builder(builder)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(append(tc.objs, tc.config)...).
		WithStatusSubresource(&talosv1alpha3.TalosConfig{}).
		WithInterceptorFuncs(tc.funcs).
		Build()
	r := &TalosConfigReconciler{Client: c, Scheme: c.Scheme(), Builder: builder}

	res, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(tc.config)})

	if (err != nil) != tc.wantErr {
		t.Fatalf("Reconcile error = %v, want error %t", err, tc.wantErr)
	}
	if got := errors.Is(err, reconcile.TerminalError(nil)); got != tc.wantTerminal {
		t.Errorf("terminal error = %t, want %t (%v)", got, tc.wantTerminal, err)
	}
	if res != tc.wantResult {
		t.Errorf("Reconcile result = %+v, want %+v", res, tc.wantResult)
	}
	if got := builder.intent != nil; got != tc.wantRendered {
		t.Errorf("rendered = %t, want %t", got, tc.wantRendered)
	}
	var got talosv1alpha3.TalosConfig
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(tc.config), &got); err != nil {
		t.Fatal(err)
	}
	checkCondition(t, got.Status.Conditions, conditionBootstrapReady, tc.wantReady, tc.wantReadyReason)
	checkCondition(t, got.Status.Conditions, conditionAccepted, tc.wantAccepted, tc.wantAcceptReason)
	// A rejection is recorded at the generation, so it isn't rendered again.
	if tc.wantAccepted == metav1.ConditionFalse && got.Status.ObservedGeneration != tc.config.Generation {
		t.Errorf("observedGeneration = %d, want %d", got.Status.ObservedGeneration, tc.config.Generation)
	}
}

// checkCondition fails unless conditions has condType with status and
// reason. An empty status means the reconcile must not have set it.
func checkCondition(t *testing.T, conditions []metav1.Condition, condType string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	c := meta.FindStatusCondition(conditions, condType)
	if status == "" {
		if c != nil && c.Reason != "Test" {
			t.Errorf("condition %s = %s/%s, want unset", condType, c.Status, c.Reason)
		}
		return
	}
	if c == nil || c.Status != status || c.Reason != reason {
		t.Errorf("condition %s = %+v, want %s/%s", condType, c, status, reason)
	}
}
