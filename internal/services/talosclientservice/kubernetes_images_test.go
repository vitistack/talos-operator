package talosclientservice

import (
	"strings"
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
)

// controlPlaneConfig is a control plane machine config whose kubelet already
// runs v1.36.5 while its control plane components are still on v1.36.3: the
// state a node was left in when only the kubelet image was checked.
const controlPlaneConfig = `version: v1alpha1
machine:
  type: controlplane
  token: abcdef.0123456789abcdef
  ca:
    crt: ""
    key: ""
  kubelet:
    image: ghcr.io/siderolabs/kubelet:v1.36.5
cluster:
  controlPlane:
    endpoint: https://10.0.0.1:6443
  apiServer:
    image: registry.k8s.io/kube-apiserver:v1.36.3
  controllerManager:
    image: registry.k8s.io/kube-controller-manager:v1.36.3
  scheduler:
    image: registry.k8s.io/kube-scheduler:v1.36.3
  proxy:
    image: registry.k8s.io/kube-proxy:v1.36.3
`

func TestKubernetesImagesConfig(t *testing.T) {
	s := NewTalosClientService()
	provider, err := configloader.NewFromBytes([]byte(controlPlaneConfig))
	if err != nil {
		t.Fatal(err)
	}

	patched, changed, err := s.kubernetesImagesConfig(provider, "v1.36.5", true)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("control plane with an updated kubelet but old component images reported as already current")
	}
	for _, image := range []string{
		"kube-apiserver:v1.36.5", "kube-controller-manager:v1.36.5", "kube-scheduler:v1.36.5", "kube-proxy:v1.36.5",
	} {
		if !strings.Contains(string(patched), image) {
			t.Errorf("patched config lacks %s", image)
		}
	}

	// Once applied, the same patch must find nothing to do; otherwise every
	// pass would apply the config again.
	applied, err := configloader.NewFromBytes(patched)
	if err != nil {
		t.Fatal(err)
	}
	if _, changed, err := s.kubernetesImagesConfig(applied, "v1.36.5", true); err != nil || changed {
		t.Errorf("config with every target image reported changed=%t err=%v, want nothing to apply", changed, err)
	}

	// A worker only gets the kubelet image, which this config already has.
	if _, changed, err := s.kubernetesImagesConfig(provider, "v1.36.5", false); err != nil || changed {
		t.Errorf("worker with the target kubelet reported changed=%t err=%v, want nothing to apply", changed, err)
	}
}

// multiDocWorkerConfig is a worker config in the Talos v1.14 multi-document
// format: the kubelet image lives in a KubeletConfig document and the installer
// image in an UnattendedInstallConfig document, not in the v1alpha1 machine section.
const multiDocWorkerConfig = `version: v1alpha1
machine:
  type: worker
  token: abcdef.0123456789abcdef
  ca:
    crt: ""
    key: ""
cluster:
  controlPlane:
    endpoint: https://10.0.0.1:6443
---
apiVersion: v1alpha1
kind: KubeletConfig
image: ghcr.io/siderolabs/kubelet:v1.37.1
---
apiVersion: v1alpha1
kind: UnattendedInstallConfig
installer:
  image: factory.talos.dev/nocloud-installer/abc:v1.14.7
`

const v1alpha1WorkerConfig = `version: v1alpha1
machine:
  type: worker
  token: abcdef.0123456789abcdef
  ca:
    crt: ""
    key: ""
  kubelet:
    image: ghcr.io/siderolabs/kubelet:v1.36.5
  install:
    image: factory.talos.dev/nocloud-installer/abc:v1.13.12
cluster:
  controlPlane:
    endpoint: https://10.0.0.1:6443
`

func TestKubeletAndInstallImage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		config           string
		wantKubeletImage string
		wantInstallImage string
	}{
		{
			name:             "v1alpha1 config",
			config:           v1alpha1WorkerConfig,
			wantKubeletImage: "ghcr.io/siderolabs/kubelet:v1.36.5",
			wantInstallImage: "factory.talos.dev/nocloud-installer/abc:v1.13.12",
		},
		{
			name:             "multi-document config",
			config:           multiDocWorkerConfig,
			wantKubeletImage: "ghcr.io/siderolabs/kubelet:v1.37.1",
			wantInstallImage: "factory.talos.dev/nocloud-installer/abc:v1.14.7",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			provider, err := configloader.NewFromBytes([]byte(tt.config))
			if err != nil {
				t.Fatal(err)
			}
			if got := kubeletImage(provider); got != tt.wantKubeletImage {
				t.Errorf("kubeletImage() = %q, want %q", got, tt.wantKubeletImage)
			}
			if got := installImage(provider); got != tt.wantInstallImage {
				t.Errorf("installImage() = %q, want %q", got, tt.wantInstallImage)
			}
		})
	}
}

// multiDocControlPlaneConfig is a Talos v1.14 control plane config, which keeps
// component images in Kube*Config documents. Talos rejects images set in the
// v1alpha1 cluster section as well.
const multiDocControlPlaneConfig = `version: v1alpha1
machine:
  type: controlplane
  token: abcdef.0123456789abcdef
  ca:
    crt: ""
    key: ""
cluster:
  controlPlane:
    endpoint: https://10.0.0.1:6443
---
apiVersion: v1alpha1
kind: KubeletConfig
image: ghcr.io/siderolabs/kubelet:v1.36.5
---
apiVersion: v1alpha1
kind: KubeAPIServerConfig
image: registry.k8s.io/kube-apiserver:v1.36.3
---
apiVersion: v1alpha1
kind: KubeControllerManagerConfig
image: registry.k8s.io/kube-controller-manager:v1.36.3
---
apiVersion: v1alpha1
kind: KubeSchedulerConfig
image: registry.k8s.io/kube-scheduler:v1.36.3
---
apiVersion: v1alpha1
kind: KubeProxyConfig
image: registry.k8s.io/kube-proxy:v1.36.3
`

func TestKubernetesImagesConfigMultiDoc(t *testing.T) {
	t.Parallel()
	s := NewTalosClientService()
	provider, err := configloader.NewFromBytes([]byte(multiDocControlPlaneConfig))
	if err != nil {
		t.Fatal(err)
	}

	patched, changed, err := s.kubernetesImagesConfig(provider, "v1.37.1", true)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("control plane on v1.36 reported as already on v1.37.1")
	}
	cfg, err := configloader.NewFromBytes(patched)
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]string{
		"kubelet":            cfg.K8sKubeletConfig().Image(),
		"apiserver":          cfg.K8sAPIServerConfig().Image(),
		"controller-manager": cfg.K8sControllerManagerConfig().Image(),
		"scheduler":          cfg.K8sSchedulerConfig().Image(),
		"proxy":              cfg.K8sProxyConfig().Image(),
	} {
		if !strings.HasSuffix(got, ":v1.37.1") {
			t.Errorf("%s image = %q, want tag v1.37.1", name, got)
		}
	}
	if n := strings.Count(string(patched), ":v1.37.1"); n != 5 {
		t.Errorf("config holds %d v1.37.1 images, want 5; a copy in the v1alpha1 document makes Talos v1.14 reject it", n)
	}

	if _, changed, err := s.kubernetesImagesConfig(cfg, "v1.37.1", true); err != nil || changed {
		t.Errorf("config with every target image reported changed=%t err=%v, want nothing to apply", changed, err)
	}

	workerPatched, _, err := s.kubernetesImagesConfig(provider, "v1.37.1", false)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := configloader.NewFromBytes(workerPatched)
	if err != nil {
		t.Fatal(err)
	}
	if got := worker.K8sAPIServerConfig().Image(); got != "registry.k8s.io/kube-apiserver:v1.36.3" {
		t.Errorf("worker patch changed apiserver image to %q", got)
	}
}
