package vitistack

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	finalizerName                      = "talos-operator.vitistack.io/talos-provisioning-finalizer"
	StatusFieldOwner client.FieldOwner = "talos-operator.vitistack.io/talos-provisioning-controller"

	// conditionReady mirrors conditionClusterProvisioned for talos-operator,
	// which reads Ready False with reason Error as "give up".
	conditionReady            = "Ready"
	conditionReadyReasonError = "Error"
)
