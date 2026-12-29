package stable

import (
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
	"github.com/sdougbrown/avenor/internal/token"
)

// newSupervisorOnReservedAddr builds a supervisor whose broker binds a reserved
// loopback address. The reservation is released before the bind, so another
// process can take the port in between: NewSupervisor then has no broker and no
// parent link, and the bind error survives only in brokerStartErr, so a test that
// waits on the broker times out without saying why. It retries on a fresh
// address until the bind holds.
func newSupervisorOnReservedAddr(t *testing.T, config func(addr string) Config) (*Supervisor, string) {
	t.Helper()
	const attempts = 5
	var lastErr error
	for i := 0; i < attempts; i++ {
		addr := reserveStableLoopbackAddr(t)
		sup := newTestSupervisor(t, config(addr))
		if sup.brokerStartErr == nil {
			return sup, addr
		}
		lastErr = sup.brokerStartErr
		_ = sup.Shutdown("kill")
	}
	t.Fatalf("the broker could not bind a reserved loopback address in %d attempts: %v", attempts, lastErr)
	return nil, ""
}

// reserveStableLoopbackAddr reserves a loopback port and releases it so a test
// can bind the same fixed address.
func reserveStableLoopbackAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("release loopback port: %v", err)
	}
	return addr
}

// awaitBrokerURLRecord waits for the broker URL record Run publishes once the
// control socket is owned, and returns its contents.
func awaitBrokerURLRecord(t *testing.T, socketPath string) string {
	t.Helper()
	path := BrokerURLPath(socketPath)
	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			return string(data)
		}
		if time.Now().After(deadline) {
			t.Fatalf("broker URL record %s never appeared: %v", path, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// runFailingStartup drives one supervisor whose config the broker URL rules
// refuse: stderr is captured while Run executes, a run still serving after the
// timeout is killed and waited on with the same bound, the control socket must
// never be bound and the broker URL record must never be published. It returns
// Run's exit code.
func runFailingStartup(t *testing.T, cfg Config, want ...string) int {
	t.Helper()
	code := 0
	stderr := captureStderr(t, func(w io.Writer) {
		cfg.Stderr = w
		sup := newTestSupervisor(t, cfg)
		done := make(chan int, 1)
		go func() { done <- sup.Run() }()
		select {
		case code = <-done:
		case <-time.After(5 * time.Second):
			_ = sup.Shutdown("kill")
			select {
			case code = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Run() did not return after Shutdown(kill)")
			}
			t.Fatal("Run() kept serving a config the broker URL rules refuse")
		}
	})
	for _, marker := range want {
		if !strings.Contains(stderr, marker) {
			t.Fatalf("stderr = %q, want it to name %q", stderr, marker)
		}
	}
	if _, err := os.Stat(cfg.ControlSocket); !os.IsNotExist(err) {
		t.Fatalf("control socket bound despite the refused startup: %v", err)
	}
	if _, err := os.Stat(BrokerURLPath(cfg.ControlSocket)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record published despite the refused startup: %v", err)
	}
	return code
}

// TestMissingBrokerListenerPublishesNoURL pins that a broker that never bound a
// listener reports no URL and publishes no record. Broker messaging is optional,
// so a supervisor whose default bind failed keeps running without one, but it
// must not advertise a listener-less "http://".
func TestMissingBrokerListenerPublishesNoURL(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-nolistener")
	sup := &Supervisor{config: Config{ControlSocket: socketPath}, broker: broker.New("")}
	t.Cleanup(func() { _ = sup.broker.Stop() })

	if got := sup.brokerURL(); got != "" {
		t.Fatalf("brokerURL() = %q with no listener bound, want empty", got)
	}
	if err := sup.publishBrokerURL(); err != nil {
		t.Fatalf("publishBrokerURL: %v", err)
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record published with no listener bound: %v", err)
	}
}

// TestAdvertiseURLWithoutListenerPublishesNoURL pins that an advertised URL
// replaces the bound address rather than standing in for a listener: the
// terminator in front of this broker has no upstream when the broker bound
// nothing, so the record must stay absent.
func TestAdvertiseURLWithoutListenerPublishesNoURL(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-advertise-nolistener")
	sup := &Supervisor{
		config:              Config{ControlSocket: socketPath},
		broker:              broker.New(""),
		brokerAdvertisedURL: "https://hub.example.com",
	}
	t.Cleanup(func() { _ = sup.broker.Stop() })

	if got := sup.externalBrokerURL(); got != "" {
		t.Fatalf("externalBrokerURL() = %q with no listener bound, want empty", got)
	}
	if err := sup.publishBrokerURL(); err != nil {
		t.Fatalf("publishBrokerURL: %v", err)
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record published with no listener bound: %v", err)
	}
}

// TestAdvertisedBrokerURLIsPublishedBesideControlSocket pins the discovery side
// of an advertised address: the record names the URL a TLS terminator or NAT
// publishes the broker under, not the address it bound, and the bound address
// still serves this host's children.
func TestAdvertisedBrokerURLIsPublishedBesideControlSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-advertise")
	sup, addr := newSupervisorOnReservedAddr(t, func(addr string) Config {
		return Config{
			ControlSocket:      socketPath,
			BrokerAddr:         addr,
			BrokerAdvertiseURL: "https://hub.example.com:8443/",
			MaxRuntimes:        1,
			Stderr:             io.Discard,
			ShutdownTimeout:    time.Second,
		}
	})
	done := startStableRun(t, sup, socketPath)

	if got := strings.TrimSpace(awaitBrokerURLRecord(t, socketPath)); got != "https://hub.example.com:8443" {
		t.Fatalf("published broker URL = %q, want the advertised URL in canonical form", got)
	}
	resp, err := http.Get("http://" + addr + "/health")
	if err != nil {
		t.Fatalf("health on the bound broker address: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health on the bound address = %d, want 200", resp.StatusCode)
	}

	if err := sup.Shutdown("graceful"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("Run() = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run() did not return after a graceful shutdown")
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("advertised broker URL record survived shutdown: %v", err)
	}
}

// TestSpawnResultKeepsTheBoundBrokerURL pins the local side: an advertised
// address is for other hosts, so the URL a spawn hands to a child on this host
// stays the bound address it can actually dial.
func TestSpawnResultKeepsTheBoundBrokerURL(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-advertise-spawn")
	sup, addr := newSupervisorOnReservedAddr(t, func(addr string) Config {
		return Config{
			ControlSocket:      socketPath,
			BrokerAddr:         addr,
			BrokerAdvertiseURL: "https://hub.example.com",
			MaxRuntimes:        1,
			Stderr:             io.Discard,
		}
	})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return &stableFakeProvider{events: make(chan events.Event, 1)}, nil
	}

	result, err := sup.spawn(SpawnParams{Prompt: "hello", Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	if want := "http://" + addr; result.BrokerURL != want {
		t.Fatalf("spawn broker_url = %q, want the bound %q", result.BrokerURL, want)
	}
}

// TestInvalidAdvertiseURLFailsStartup pins that a value a peer could not post
// to stops startup before any surface is bound or published: the operator asked
// for this address, so silently falling back to the bound one would hide it.
func TestInvalidAdvertiseURLFailsStartup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if code := runFailingStartup(t, Config{
		ControlSocket:      newStableSocketPath(t, "brokerurl-advertise-invalid"),
		BrokerAdvertiseURL: "hub.example.com:8787",
		MaxRuntimes:        1,
	}, "broker advertise URL", "hub.example.com:8787"); code != 1 {
		t.Fatalf("Run() = %d, want 1 for an unreachable advertised URL", code)
	}
}

// TestInvalidParentURLFailsStartup pins that a parent URL a peer could not
// post to stops startup like an invalid advertised URL: a malformed value
// must surface as one start_failed naming the typo, not as a branch that
// silently never registers with its parent.
func TestInvalidParentURLFailsStartup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if code := runFailingStartup(t, Config{
		ControlSocket:     newStableSocketPath(t, "brokerurl-parent-invalid"),
		BrokerParentURL:   "hub.example.com:8787",
		BrokerParentToken: "link-token",
		MaxRuntimes:       1,
	}, "broker parent URL", "hub.example.com:8787"); code != 1 {
		t.Fatalf("Run() = %d, want 1 for an unreachable parent URL", code)
	}
}

func TestBrokerURLPublishedBesideControlSocket(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-publish")
	sup := newTestSupervisor(t, Config{
		ControlSocket:   socketPath,
		MaxRuntimes:     1,
		Stderr:          io.Discard,
		ShutdownTimeout: time.Second,
	})
	done := startStableRun(t, sup, socketPath)

	record := strings.TrimSpace(awaitBrokerURLRecord(t, socketPath))
	parsed, err := url.Parse(record)
	if err != nil {
		t.Fatalf("published broker URL %q does not parse: %v", record, err)
	}
	if parsed.Scheme != "http" {
		t.Fatalf("published broker URL %q has scheme %q, want http", record, parsed.Scheme)
	}
	if parsed.Host != sup.broker.Addr() {
		t.Fatalf("published broker URL host = %q, want the bound address %q", parsed.Host, sup.broker.Addr())
	}
	if host, port, err := net.SplitHostPort(sup.broker.Addr()); err != nil || host != "127.0.0.1" || port == "" || port == "0" {
		t.Fatalf("bound broker address = %q (host %q, port %q), want concrete loopback with an ephemeral port", sup.broker.Addr(), host, port)
	}
	info, err := os.Stat(BrokerURLPath(socketPath))
	if err != nil {
		t.Fatalf("stat broker URL record: %v", err)
	}
	if goruntime.GOOS != "windows" {
		if mode := info.Mode().Perm(); mode != 0o600 {
			t.Fatalf("broker URL record mode = %o, want 600", mode)
		}
	}

	if err := sup.Shutdown("graceful"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("Run() = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run() did not return after a graceful shutdown")
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record survived shutdown: %v", err)
	}
}

// TestBrokerURLShutdownPreservesChangedRecord pins that shutdown removes only
// the record this supervisor published: a record another writer replaced is
// left exactly as that writer left it.
func TestBrokerURLShutdownPreservesChangedRecord(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-changed")
	sup := newTestSupervisor(t, Config{
		ControlSocket:   socketPath,
		MaxRuntimes:     1,
		Stderr:          io.Discard,
		ShutdownTimeout: time.Second,
	})
	done := startStableRun(t, sup, socketPath)
	awaitBrokerURLRecord(t, socketPath)

	foreign := "http://foreign.invalid:1/replaced\n"
	if err := os.WriteFile(BrokerURLPath(socketPath), []byte(foreign), 0o600); err != nil {
		t.Fatalf("overwrite broker URL record: %v", err)
	}
	if err := sup.Shutdown("graceful"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("Run() = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run() did not return after a graceful shutdown")
	}
	data, err := os.ReadFile(BrokerURLPath(socketPath))
	if err != nil {
		t.Fatalf("changed broker URL record removed by shutdown: %v", err)
	}
	if got := string(data); got != foreign {
		t.Fatalf("changed broker URL record = %q, want it untouched as %q", got, foreign)
	}
}

// TestCompetingSupervisorLeavesLiveBrokerURLRecord pins that a supervisor that
// loses the control socket neither overwrites nor removes the live owner's
// record.
func TestCompetingSupervisorLeavesLiveBrokerURLRecord(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-competition")
	owner := newTestSupervisor(t, Config{
		ControlSocket:   socketPath,
		MaxRuntimes:     1,
		Stderr:          io.Discard,
		ShutdownTimeout: time.Second,
	})
	done := startStableRun(t, owner, socketPath)
	ownerRecord := strings.TrimSpace(awaitBrokerURLRecord(t, socketPath))

	competitor := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		MaxRuntimes:   1,
		Stderr:        io.Discard,
	})
	if code := competitor.Run(); code != 1 {
		t.Fatalf("competing Run() = %d, want 1", code)
	}
	after, err := os.ReadFile(BrokerURLPath(socketPath))
	if err != nil {
		t.Fatalf("competing supervisor removed the live record: %v", err)
	}
	if got := strings.TrimSpace(string(after)); got != ownerRecord {
		t.Fatalf("record after the competing start = %q, want the live owner's %q", got, ownerRecord)
	}

	if err := owner.Shutdown("graceful"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("owner Run() did not return after a graceful shutdown")
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record survived the owner's shutdown: %v", err)
	}
}

// TestStartupFailureLeavesRecordItNeverPublished pins that a supervisor whose
// control socket acquisition fails leaves an existing record at that path alone:
// it was never this process's to remove.
func TestStartupFailureLeavesRecordItNeverPublished(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("Windows directory modes do not deny control lock creation")
	}
	if os.Geteuid() == 0 {
		t.Skip("root keeps an unwritable directory writable, so the control lock cannot be denied")
	}
	t.Setenv("HOME", t.TempDir())
	dir, err := os.MkdirTemp("", "ast-brokerurl-foreign-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(dir, 0o700)
		_ = os.RemoveAll(dir)
	})
	socketPath := dir + "/foreign.sock"
	foreign := "http://foreign.invalid:1\n"
	if err := os.WriteFile(BrokerURLPath(socketPath), []byte(foreign), 0o600); err != nil {
		t.Fatalf("write foreign broker URL record: %v", err)
	}
	// The socket directory cannot host the control lock, so acquisition fails
	// before this supervisor publishes anything.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("make socket dir unwritable: %v", err)
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		MaxRuntimes:   1,
		Stderr:        io.Discard,
	})
	if code := sup.Run(); code != 1 {
		t.Fatalf("Run() = %d, want 1 when the control socket cannot be acquired", code)
	}
	data, err := os.ReadFile(BrokerURLPath(socketPath))
	if err != nil {
		t.Fatalf("foreign broker URL record removed by a startup that never published: %v", err)
	}
	if got := string(data); got != foreign {
		t.Fatalf("foreign broker URL record = %q, want it untouched", got)
	}
}

func TestBrokerURLRecordRemovedWhenStartupFailsAfterPublication(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokerurl-late-failure")
	debugListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy http debug port: %v", err)
	}
	defer debugListener.Close()

	sup := newTestSupervisor(t, Config{
		ControlSocket: socketPath,
		HTTPDebug:     debugListener.Addr().String(),
		MaxRuntimes:   1,
		Stderr:        io.Discard,
	})
	if code := sup.Run(); code != 1 {
		t.Fatalf("Run() = %d, want 1 when the http debug listener cannot bind", code)
	}
	if _, err := os.Stat(BrokerURLPath(socketPath)); !os.IsNotExist(err) {
		t.Fatalf("broker URL record survived a startup failure: %v", err)
	}
	if _, err := os.Stat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("control socket survived a startup failure: %v", err)
	}
	resp, err := http.Get("http://" + sup.broker.Addr() + "/health")
	if err == nil {
		resp.Body.Close()
		t.Fatalf("broker still served %s after Run returned", sup.broker.Addr())
	}
}

// TestSupervisorBindsConfiguredBrokerAddr pins that Config.BrokerAddr reaches
// the broker listener, so a fixed hub port is what gets published.
func TestSupervisorBindsConfiguredBrokerAddr(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	socketPath := newStableSocketPath(t, "brokeraddr")
	sup, addr := newSupervisorOnReservedAddr(t, func(addr string) Config {
		return Config{
			ControlSocket: socketPath,
			BrokerAddr:    addr,
			MaxRuntimes:   1,
			Stderr:        io.Discard,
		}
	})
	t.Cleanup(func() { _ = sup.broker.Stop() })

	if got := sup.broker.Addr(); got != addr {
		t.Fatalf("broker address = %q, want the configured %q", got, addr)
	}
	resp, err := http.Get("http://" + addr + "/health")
	if err != nil {
		t.Fatalf("health on the configured broker address: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health = %d, want 200", resp.StatusCode)
	}
}

func TestConfiguredBindFailureFailsStartup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy port: %v", err)
	}
	defer occupied.Close()
	addr := occupied.Addr().String()
	socketPath := newStableSocketPath(t, "brokeraddr-occupied")

	stderr := captureStderr(t, func(w io.Writer) {
		sup := newTestSupervisor(t, Config{
			ControlSocket: socketPath,
			BrokerAddr:    addr,
			MaxRuntimes:   1,
			Stderr:        w,
		})
		if code := sup.Run(); code != 1 {
			t.Fatalf("Run() = %d, want 1 when the configured broker address is occupied", code)
		}
	})
	if !strings.Contains(stderr, addr) {
		t.Fatalf("stderr = %q, want it to name the occupied broker address %q", stderr, addr)
	}
	if _, err := os.Stat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("control socket bound despite the broker bind failure: %v", err)
	}
}

func TestWildcardBrokerAddrIsRejected(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:0", "[::]:0", "[::%lo]:0", "[::ffff:0.0.0.0]:0", ":0"} {
		t.Run(addr, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			socketPath := newStableSocketPath(t, "brokeraddr-wildcard")
			stderr := captureStderr(t, func(w io.Writer) {
				sup := newTestSupervisor(t, Config{
					ControlSocket: socketPath,
					BrokerAddr:    addr,
					MaxRuntimes:   1,
					Stderr:        w,
				})
				if got := sup.broker.Addr(); got != "" {
					t.Fatalf("broker bound %q for a wildcard address", got)
				}
				if code := sup.Run(); code != 1 {
					t.Fatalf("Run() = %d, want 1 for a wildcard broker address", code)
				}
			})
			if !strings.Contains(stderr, "wildcard") {
				t.Fatalf("stderr = %q, want the wildcard-bind refusal", stderr)
			}
			if !strings.Contains(stderr, "concrete interface address") {
				t.Fatalf("stderr = %q, want it to point at a concrete interface address", stderr)
			}
			if _, err := os.Stat(socketPath); !os.IsNotExist(err) {
				t.Fatalf("control socket bound despite the wildcard broker address: %v", err)
			}
		})
	}
}

// TestAdvertisedURLWithoutConcreteBindIsRejected pins that an advertised URL is
// only honored over a listener the operator named: an ephemeral bind chooses a
// port the advertised URL hides, so a TLS terminator could not be pointed at it
// and a parent relay could not back it. The refusal is fatal, before any
// socket or record, naming the two flags involved.
func TestAdvertisedURLWithoutConcreteBindIsRejected(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if code := runFailingStartup(t, Config{
		ControlSocket:      newStableSocketPath(t, "brokerurl-advertise-ephemeral"),
		BrokerAdvertiseURL: "https://hub.example.com:8443",
		MaxRuntimes:        1,
	}, "--broker-advertise-url", "--broker-addr", token.EnvBrokerAdvertiseURL); code != 1 {
		t.Fatalf("Run() = %d, want 1 for an advertised URL over an ephemeral bind", code)
	}
}
