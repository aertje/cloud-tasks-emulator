//go:build conformance
// +build conformance

package conformance_test

import (
	"context"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	cloudtasks "cloud.google.com/go/cloudtasks/apiv2"

	"github.com/aertje/cloud-tasks-emulator/test/conformance"
	"github.com/aertje/cloud-tasks-emulator/test/conformance/receiver"
)

const (
	errorsGoldenPath    = "golden/errors.json"
	happyPathGoldenPath = "golden/happypath.json"
	dispatchGoldenPath  = "golden/dispatch.json"
)

// transport is one way of reaching the emulator's API. The batteries only see
// the official client, so each replays unchanged over every transport and is
// held to the same golden: the API must behave identically whichever wire
// format carries it.
type transport struct {
	name string
	// dial connects the official client to a running emulator.
	dial func(ctx context.Context, e emulatorAddrs) (*cloudtasks.Client, error)
}

var (
	grpcTransport = transport{
		name: "grpc",
		dial: func(ctx context.Context, e emulatorAddrs) (*cloudtasks.Client, error) {
			return conformance.NewEmulatorClient(ctx, e.grpc)
		},
	}
	restTransport = transport{
		name: "rest",
		dial: func(ctx context.Context, e emulatorAddrs) (*cloudtasks.Client, error) {
			return conformance.NewEmulatorRESTClient(ctx, e.restURL)
		},
	}

	transports = []transport{grpcTransport, restTransport}
)

// newClient starts a fresh emulator, with any extraEnv entries ("KEY=value")
// added to its environment, and returns a client connected to it over this
// transport. Both are torn down on test cleanup.
func (tr transport) newClient(ctx context.Context, t *testing.T, extraEnv ...string) *cloudtasks.Client {
	t.Helper()

	client, err := tr.dial(ctx, startEmulator(t, extraEnv...))
	if err != nil {
		t.Fatalf("dial emulator over %s: %v", tr.name, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// TestEmulatorErrors builds and starts the emulator, replays the error battery
// against it, and asserts every captured code+template matches the golden
// snapshot recorded from the real API.
//
//	go test -tags conformance ./test/conformance/
//
// Skips if the golden file is absent (record it first - see cmd/record).
func TestEmulatorErrors(t *testing.T) {
	if _, err := os.Stat(errorsGoldenPath); os.IsNotExist(err) {
		t.Skipf("no error golden at %s; record it with cmd/record -target=real", errorsGoldenPath)
	}
	golden, err := conformance.LoadErrors(errorsGoldenPath)
	if err != nil {
		t.Fatalf("load error golden: %v", err)
	}

	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			client := tr.newClient(ctx, t)

			results := conformance.RunErrors(ctx, client, conformance.RunOptions{
				Project:  "conformance-test",
				Location: "us-central1",
				Prefix:   "emu",
				Variants: 2,
			})

			diverged := make(map[string]bool)
			for _, d := range conformance.CompareErrors(golden, results) {
				diverged[d.Case] = true
				if reason, known := conformance.KnownDivergences[d.Case]; known {
					t.Logf("KNOWN divergence %s (%s):\n%s", d.Case, reason, d.String())
					continue
				}
				t.Errorf("%s", d.String())
			}

			// Flag accepted gaps that have started matching - the ledger entry can go.
			for name := range conformance.KnownDivergences {
				if !diverged[name] {
					t.Errorf("case %q is listed in KnownDivergences but now matches real Cloud Tasks; remove it from the ledger", name)
				}
			}
		})
	}
}

// TestEmulatorHappyPath replays the happy-path battery against the emulator and
// asserts the headers and body it echoes back at each read stage match the
// golden recorded from the real API (see RunHappyPath for what each stage
// probes, including the BASIC/FULL view division of the body).
//
//	go test -tags conformance ./test/conformance/
//
// Skips if the happy-path golden is absent (record it with
// `cmd/record -kind=happypath -target=real`).
func TestEmulatorHappyPath(t *testing.T) {
	if _, err := os.Stat(happyPathGoldenPath); os.IsNotExist(err) {
		t.Skipf("no happy-path golden at %s; record it with cmd/record -kind=happypath -target=real", happyPathGoldenPath)
	}
	golden, err := conformance.LoadHappyPath(happyPathGoldenPath)
	if err != nil {
		t.Fatalf("load happy-path golden: %v", err)
	}

	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			client := tr.newClient(ctx, t)

			snaps := conformance.RunHappyPath(ctx, client, conformance.RunOptions{
				Project:  "conformance-test",
				Location: "us-central1",
				Prefix:   "emu",
			})

			for _, d := range conformance.CompareHappyPath(golden, snaps) {
				t.Errorf("%s", d.String())
			}
		})
	}
}

// TestEmulatorDispatch replays the dispatch battery against the emulator and
// asserts the headers it puts on the wire when it dispatches - and re-dispatches
// - a task match the golden recorded from real Cloud Tasks (see RunDispatch for
// what it observes, including the retry-only TaskPreviousResponse/TaskRetryReason
// headers).
//
//	go test -tags conformance ./test/conformance/
//
// It is hermetic: a local receiver stands in for the deployed App Engine app.
// Emulator HTTP-target tasks point straight at it, and App Engine-target tasks
// reach it via APP_ENGINE_EMULATOR_HOST, so no real Cloud Tasks or App Engine
// deploy is involved - only the golden was recorded from real (see
// test/conformance/receiver).
//
// Skips if the dispatch golden is absent (record it with
// `cmd/record -kind=dispatch -target=real -receiver-url=...`).
func TestEmulatorDispatch(t *testing.T) {
	if _, err := os.Stat(dispatchGoldenPath); os.IsNotExist(err) {
		t.Skipf("no dispatch golden at %s; record it with cmd/record -kind=dispatch -target=real", dispatchGoldenPath)
	}
	golden, err := conformance.LoadDispatch(dispatchGoldenPath)
	if err != nil {
		t.Fatalf("load dispatch golden: %v", err)
	}

	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			recv := httptest.NewServer(receiver.NewHandler())
			defer recv.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			client := tr.newClient(ctx, t, "APP_ENGINE_EMULATOR_HOST="+recv.URL)

			snaps := conformance.RunDispatch(ctx, client, conformance.RunOptions{
				Project:  "conformance-test",
				Location: "us-central1",
				Prefix:   "emu",
			}, recv.URL)

			for _, d := range conformance.CompareDispatch(golden, snaps) {
				t.Errorf("%s", d.String())
			}
		})
	}
}

// emulatorAddrs is where a started emulator serves each transport.
type emulatorAddrs struct {
	grpc    string // host:port
	restURL string // base URL
}

// startEmulator builds the emulator from the repo root, runs it with gRPC and
// REST on free ports and the process environment plus any extraEnv entries
// ("KEY=value"), and returns its addresses. The process is killed on test
// cleanup.
func startEmulator(t *testing.T, extraEnv ...string) emulatorAddrs {
	t.Helper()

	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	bin := filepath.Join(t.TempDir(), "emulator")
	build := exec.Command("go", "build", "-o", bin, "./cmd/emulator")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build emulator: %v\n%s", err, out)
	}

	port, restPort := freePort(t), freePort(t)
	cmd := exec.Command(bin, "-port", port, "-rest-port", restPort)
	cmd.Env = append(os.Environ(), extraEnv...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start emulator: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	addrs := emulatorAddrs{
		grpc:    "localhost:" + port,
		restURL: "http://localhost:" + restPort,
	}
	waitForListen(t, addrs.grpc)
	waitForListen(t, "localhost:"+restPort)
	return addrs
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func waitForListen(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("emulator did not start listening on %s", addr)
}
