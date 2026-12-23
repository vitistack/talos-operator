package main

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// readCredentials reads v1's Secret. v2's Secrets, where they exist, are
// checked by the dry run of the writes.
func (a *adopter) readCredentials(
	ctx context.Context,
	kc *vitistackv1alpha3.KubernetesCluster,
	clusterID string,
) (credentials, error) {
	name := a.secretPrefix + clusterID
	var v1 corev1.Secret
	if err := get(ctx, a.client, client.ObjectKey{Namespace: kc.Namespace, Name: name}, &v1, "Secret "+name); err != nil {
		return credentials{}, err
	}
	if id, ok := v1.Labels[v1ClusterIDLabel]; ok && id != clusterID {
		return credentials{}, fmt.Errorf("v1 Secret %s is labelled with cluster ID %s, want %s", name, id, clusterID)
	}
	if v1.DeletionTimestamp != nil {
		return credentials{}, fmt.Errorf("v1 Secret %s is being deleted", name)
	}
	for _, key := range []string{v1TalosconfigKey, v1SecretsBundleKey, v1KubeconfigKey} {
		if len(v1.Data[key]) == 0 {
			return credentials{}, fmt.Errorf("v1 Secret %s has no %q", name, key)
		}
	}
	creds := credentials{
		talosconfig:   v1.Data[v1TalosconfigKey],
		secretsBundle: v1.Data[v1SecretsBundleKey],
		kubeconfig:    v1.Data[v1KubeconfigKey],
	}
	return creds, nil
}

// planned is an object adoption creates. One that exists already is read
// into got and must pass check.
type planned struct {
	kind  string
	want  client.Object
	got   client.Object
	check func() error
}

func plannedSecret(want *corev1.Secret) planned {
	got := &corev1.Secret{}
	return planned{kind: "Secret", want: want, got: got, check: func() error { return checkSecret(got, want) }}
}

func (ad *adoption) plannedTalosConfig(m *vitistackv1alpha3.Machine) planned {
	want, got := ad.talosConfig(m), &talosv1alpha3.TalosConfig{}
	return planned{
		kind:  "TalosConfig",
		want:  want,
		got:   got,
		check: func() error { return checkTalosConfig(got, want, m) },
	}
}

// existing reads p's object into p.got and reports whether there is one.
func (a *adopter) existing(ctx context.Context, p planned) (bool, error) {
	err := a.client.Get(ctx, client.ObjectKeyFromObject(p.want), p.got)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("getting %s %s: %w", p.kind, p.want.GetName(), err)
	}
	return true, nil
}

// checkSecret refuses an existing v2 Secret that is not the one adoption
// creates.
func checkSecret(got, want *corev1.Secret) error {
	switch {
	case got.DeletionTimestamp != nil:
		return fmt.Errorf("v2 Secret %s is being deleted", got.Name)
	case !sameData(got.Data, want.Data):
		return fmt.Errorf("v2 Secret %s exists with other content", got.Name)
	}
	return nil
}

// checkTalosConfig refuses an existing TalosConfig that is not the one
// adoption creates for m. One with an install record would hand v2 an
// upgrade step adoption never checked.
func checkTalosConfig(got, want *talosv1alpha3.TalosConfig, m *vitistackv1alpha3.Machine) error {
	switch {
	case got.DeletionTimestamp != nil:
		return fmt.Errorf("TalosConfig %s is being deleted", got.Name)
	case !metav1.IsControlledBy(got, m) || !sameSpec(got.Spec, want.Spec):
		return fmt.Errorf("TalosConfig %s exists and is not the one adoption creates", got.Name)
	case got.Status.Install != nil:
		return fmt.Errorf("TalosConfig %s has an install record %+v", got.Name, *got.Status.Install)
	}
	return nil
}
