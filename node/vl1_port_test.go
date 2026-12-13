/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	swarmpb "github.com/bbmumford/swarm/proto/pb"
)

// startEphemeralVL1Runtime starts a runtime with VL1 enabled and no port named,
// holding no partition, so its one listener is the unpartitioned transport's.
func startEphemeralVL1Runtime(t *testing.T, service string) *Runtime {
	t.Helper()
	t.Setenv(EnvNodeIdentitySeed, "")
	t.Setenv(EnvFlyMachineID, "")
	dir := t.TempDir()
	rt, err := Initialize(Config{
		ServiceName: service,
		DataDir:     dir,
		NetworkKeys: []string{seedJoinTestKey},
		VL1:         VL1TransportConfig{Enabled: true, UDPPort: 0},
		LAD:         LADDirectoryConfig{Storage: "local", LocalDir: filepath.Join(dir, "lad"), BootstrapHosts: "127.0.0.1:9"},
	})
	if err != nil {
		t.Fatalf("Initialize %s: %v", service, err)
	}
	t.Cleanup(func() { _ = rt.Shutdown() })
	return rt
}

// socketPort is the port the unpartitioned transport's listener socket holds,
// read from the socket, not from anything the runtime recorded.
func socketPort(t *testing.T, rt *Runtime) int {
	t.Helper()
	if rt.unpartitionedTransport == nil {
		t.Fatal("the runtime holds no unpartitioned transport")
	}
	pc := rt.unpartitionedTransport.QUICPacketConn()
	if pc == nil {
		t.Fatal("VL1 is enabled with UDPPort 0 and no listener was started")
	}
	ua, ok := pc.LocalAddr().(*net.UDPAddr)
	if !ok || ua.Port <= 0 {
		t.Fatalf("the listener socket's address is %v, want a UDP address with a port", pc.LocalAddr())
	}
	return ua.Port
}

// VL1.Enabled is the listener's one switch: UDPPort 0 binds an ephemeral port,
// and VL1UDPPort reports the port the socket holds.
func TestUDPPortZeroBindsAnEphemeralPortAndTheRuntimeRecordsIt(t *testing.T) {
	rt := startEphemeralVL1Runtime(t, "vl1-port-test")
	if got, want := rt.VL1UDPPort(), socketPort(t, rt); got != want {
		t.Fatalf("VL1UDPPort = %d, want %d, the port the listener socket holds", got, want)
	}
}

// The noise-UDP candidates a node on an ephemeral port advertises name the port
// its listener bound, so a peer dialing one reaches that listener.
func TestTheNoiseUDPAdvertCarriesTheBoundPort(t *testing.T) {
	onPrivateOnlyHost(t)
	rt := startEphemeralVL1Runtime(t, "vl1-advert-test")
	want := socketPort(t, rt)

	si := &SwarmIntegration{Publisher: &PeerPublisher{}}
	rt.advertiseSwarmListeners(si)

	n := 0
	for _, a := range si.Publisher.Addresses() {
		if a.Transport != swarmpb.Address_NOISE_UDP {
			continue
		}
		n++
		if a.Port != uint32(want) {
			t.Errorf("noise-UDP candidate %s:%d, want port %d, the one the listener bound", a.Host, a.Port, want)
		}
	}
	if n == 0 {
		t.Fatalf("no noise-UDP candidate advertised for a node listening on %d", want)
	}
}

// The upgrade request a joiner sends and the 101 answer a seed writes each state
// the port its own listener bound.
func TestTheUpgradeHeadersStateTheBoundPorts(t *testing.T) {
	seed := startEphemeralVL1Runtime(t, "vl1-header-seed")
	joiner := startEphemeralVL1Runtime(t, "vl1-header-joiner")

	var asked atomic.Value // string: the joiner's X-VL1-UDP-Port as the seed received it
	h := seed.BootstrapHandler()
	mux := http.NewServeMux()
	mux.HandleFunc("/mesh/vl1", func(w http.ResponseWriter, r *http.Request) {
		asked.Store(r.Header.Get("X-VL1-UDP-Port"))
		h(w, r)
	})
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := joiner.dialSeed(ctx, strings.TrimPrefix(srv.URL, "https://"), roots)
	if err != nil {
		t.Fatalf("dialSeed: %v", err)
	}
	// The joined stream is not used here; closing it only releases it.
	defer func() { _ = res.conn.Close() }()

	if got, want := res.resp.Header.Get("X-VL1-UDP-Port"), strconv.Itoa(socketPort(t, seed)); got != want {
		t.Errorf("the seed's 101 answer states X-VL1-UDP-Port %q, want %q, the port its listener bound", got, want)
	}
	got, _ := asked.Load().(string)
	if want := strconv.Itoa(socketPort(t, joiner)); got != want {
		t.Errorf("the joiner's upgrade request states X-VL1-UDP-Port %q, want %q, the port its listener bound", got, want)
	}
}

// A coordinated hole-punch's candidates name the recorded VL1 port.
func TestThePunchCandidatesCarryTheRecordedPort(t *testing.T) {
	rt := &Runtime{}
	rt.vl1Port.Store(4242)
	rt.setPublicIP("203.0.113.7")

	got := rt.localPunchCandidates()
	if len(got) != 1 || got[0].String() != "203.0.113.7:4242" {
		t.Fatalf("punch candidates = %v, want [203.0.113.7:4242]", got)
	}
}

// 0 is a port (an ephemeral one); a value no socket can bind is refused by
// Validate, before anything is opened.
func TestValidateRefusesAVL1PortNoSocketCanBind(t *testing.T) {
	cfg := func(port int) Config {
		return Config{
			ServiceName: "vl1-validate-test",
			DataDir:     t.TempDir(),
			NetworkKeys: []string{seedJoinTestKey},
			VL1:         VL1TransportConfig{Enabled: true, UDPPort: port},
		}
	}
	for _, port := range []int{0, 1, 65535} {
		c := cfg(port)
		if err := c.Validate(); err != nil {
			t.Errorf("Validate refused VL1 UDP port %d: %v", port, err)
		}
	}
	for _, port := range []int{-1, 65536} {
		c := cfg(port)
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), "outside 0-65535") {
			t.Errorf("Validate with VL1 UDP port %d = %v, want the out-of-range refusal", port, err)
		}
	}
}
