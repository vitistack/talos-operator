package talos

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	cosiapi "github.com/cosi-project/runtime/api/v1alpha1"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/cosi-project/runtime/pkg/state/impl/inmem"
	cosiserver "github.com/cosi-project/runtime/pkg/state/protobuf/server"
	"github.com/siderolabs/talos/pkg/machinery/api/common"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/extensions"
	"github.com/siderolabs/talos/pkg/machinery/resources/network"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"
)

// rpcUpgrade names the Upgrade RPC in fakeNode.errs.
const rpcUpgrade = "Upgrade"

// fakeNode is an in-process Talos node: the gRPC services the adapter calls,
// served over mutual TLS on loopback so tests use the real Talos client.
type fakeNode struct {
	version    string
	bootID     string
	members    []*machine.EtcdMember
	alarms     []*machine.EtcdMemberAlarm
	exitCode   int32
	noExitCode bool
	// errs fails the named RPC with the given error.
	errs map[string]error

	mu             sync.Mutex
	queriedLocal   []bool
	forfeits       int
	reboots        int
	pulled         []string
	pullNamespaces []common.ContainerdNamespace
	upgraded       []string
	upgradeDrivers []common.ContainerDriver
	machineStatus  runtime.MachineStatusSpec
	hostname       string
	// platform is the PlatformMetadata platform; "" leaves the resource out.
	platform   string
	extensions []extensions.Metadata
}

func (n *fakeNode) fail(method string) error {
	return n.errs[method]
}

type machineServer struct {
	machine.UnimplementedMachineServiceServer
	n *fakeNode
}

func (s machineServer) Version(context.Context, *emptypb.Empty) (*machine.VersionResponse, error) {
	if err := s.n.fail("Version"); err != nil {
		return nil, err
	}
	return &machine.VersionResponse{Messages: []*machine.Version{{Version: &machine.VersionInfo{Tag: s.n.version}}}}, nil
}

func (s machineServer) Read(req *machine.ReadRequest, srv grpc.ServerStreamingServer[common.Data]) error {
	if err := s.n.fail("Read"); err != nil {
		return err
	}
	if req.GetPath() != "/proc/sys/kernel/random/boot_id" {
		return fmt.Errorf("unexpected path %q", req.GetPath())
	}
	return srv.Send(&common.Data{Bytes: []byte(s.n.bootID + "\n")})
}

func (s machineServer) Reboot(context.Context, *machine.RebootRequest) (*machine.RebootResponse, error) {
	if err := s.n.fail("Reboot"); err != nil {
		return nil, err
	}
	s.n.mu.Lock()
	defer s.n.mu.Unlock()
	s.n.reboots++
	return &machine.RebootResponse{Messages: []*machine.Reboot{{}}}, nil
}

func (s machineServer) EtcdMemberList(_ context.Context, req *machine.EtcdMemberListRequest) (*machine.EtcdMemberListResponse, error) {
	if err := s.n.fail("EtcdMemberList"); err != nil {
		return nil, err
	}
	s.n.mu.Lock()
	defer s.n.mu.Unlock()
	s.n.queriedLocal = append(s.n.queriedLocal, req.GetQueryLocal())
	return &machine.EtcdMemberListResponse{Messages: []*machine.EtcdMembers{{Members: s.n.members}}}, nil
}

func (s machineServer) EtcdAlarmList(context.Context, *emptypb.Empty) (*machine.EtcdAlarmListResponse, error) {
	if err := s.n.fail("EtcdAlarmList"); err != nil {
		return nil, err
	}
	return &machine.EtcdAlarmListResponse{Messages: []*machine.EtcdAlarm{{MemberAlarms: s.n.alarms}}}, nil
}

func (s machineServer) EtcdForfeitLeadership(context.Context, *machine.EtcdForfeitLeadershipRequest) (*machine.EtcdForfeitLeadershipResponse, error) {
	if err := s.n.fail("EtcdForfeitLeadership"); err != nil {
		return nil, err
	}
	s.n.mu.Lock()
	defer s.n.mu.Unlock()
	s.n.forfeits++
	return &machine.EtcdForfeitLeadershipResponse{Messages: []*machine.EtcdForfeitLeadership{{}}}, nil
}

type imageServer struct {
	machine.UnimplementedImageServiceServer
	n *fakeNode
}

func (s imageServer) Pull(req *machine.ImageServicePullRequest, srv grpc.ServerStreamingServer[machine.ImageServicePullResponse]) error {
	if err := s.n.fail("Pull"); err != nil {
		return err
	}
	s.n.mu.Lock()
	s.n.pulled = append(s.n.pulled, req.GetImageRef())
	s.n.pullNamespaces = append(s.n.pullNamespaces, req.GetContainerd().GetNamespace())
	s.n.mu.Unlock()
	return srv.Send(&machine.ImageServicePullResponse{Response: &machine.ImageServicePullResponse_Name{Name: req.GetImageRef()}})
}

type lifecycleServer struct {
	machine.UnimplementedLifecycleServiceServer
	n *fakeNode
}

func (s lifecycleServer) Upgrade(req *machine.LifecycleServiceUpgradeRequest, srv grpc.ServerStreamingServer[machine.LifecycleServiceUpgradeResponse]) error {
	if err := s.n.fail(rpcUpgrade); err != nil {
		return err
	}
	s.n.mu.Lock()
	s.n.upgraded = append(s.n.upgraded, req.GetSource().GetImageName())
	s.n.upgradeDrivers = append(s.n.upgradeDrivers, req.GetContainerd().GetDriver())
	s.n.mu.Unlock()
	progress := &machine.LifecycleServiceUpgradeResponse{Progress: &machine.LifecycleServiceInstallProgress{
		Response: &machine.LifecycleServiceInstallProgress_Message{Message: "installing"},
	}}
	if err := srv.Send(progress); err != nil {
		return err
	}
	if s.n.noExitCode {
		return nil
	}
	return srv.Send(&machine.LifecycleServiceUpgradeResponse{Progress: &machine.LifecycleServiceInstallProgress{
		Response: &machine.LifecycleServiceInstallProgress_ExitCode{ExitCode: s.n.exitCode},
	}})
}

// start serves n on loopback and returns its address, used as the node IP,
// and a talosconfig trusted by it.
func (n *fakeNode) start(t *testing.T) (string, []byte) {
	t.Helper()

	ca, caKey := newCert(t, nil, nil, &x509.Certificate{
		Subject:               pkix.Name{CommonName: "talos"},
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	})
	serverCert, serverKey := newCert(t, ca, caKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "node"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	clientCert, clientKey := newCert(t, ca, caKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "admin", Organization: []string{"os:admin"}},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	pool := x509.NewCertPool()
	pool.AddCert(ca)

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{serverCert.Raw}, PrivateKey: serverKey}},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	})))
	machine.RegisterMachineServiceServer(srv, machineServer{n: n})
	machine.RegisterImageServiceServer(srv, imageServer{n: n})
	machine.RegisterLifecycleServiceServer(srv, lifecycleServer{n: n})
	cosiapi.RegisterStateServer(srv, cosiserver.NewState(n.resources(t)))

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)

	b64 := func(typ string, der []byte) string {
		return base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}))
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	talosconfig := fmt.Sprintf("context: test\ncontexts:\n  test:\n    endpoints: [192.0.2.1]\n    ca: %s\n    crt: %s\n    key: %s\n",
		b64("CERTIFICATE", ca.Raw), b64("CERTIFICATE", clientCert.Raw), b64("PRIVATE KEY", keyDER))
	return l.Addr().String(), []byte(talosconfig)
}

func (n *fakeNode) resources(t *testing.T) state.CoreState {
	t.Helper()
	st := state.WrapCore(inmem.NewState())
	ctx := t.Context()

	ms := runtime.NewMachineStatus()
	*ms.TypedSpec() = n.machineStatus
	hs := network.NewHostnameStatus(network.NamespaceName, network.HostnameID)
	hs.TypedSpec().Hostname = n.hostname
	if err := st.Create(ctx, ms); err != nil {
		t.Fatal(err)
	}
	if err := st.Create(ctx, hs); err != nil {
		t.Fatal(err)
	}
	if n.platform != "" {
		pm := runtime.NewPlatformMetadataSpec(runtime.NamespaceName, runtime.PlatformMetadataID)
		pm.TypedSpec().Platform = n.platform
		if err := st.Create(ctx, pm); err != nil {
			t.Fatal(err)
		}
	}
	for i, m := range n.extensions {
		es := runtime.NewExtensionStatus(runtime.NamespaceName, strconv.Itoa(i))
		es.TypedSpec().Metadata = m
		if err := st.Create(ctx, es); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func newCert(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, tmpl *x509.Certificate) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore = time.Now().Add(-time.Hour)
	tmpl.NotAfter = time.Now().Add(time.Hour)
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}
