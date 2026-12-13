package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	// Embed the timezone database: the Docker image is bare Alpine with no
	// tzdata package, and the server renders a schedule time in US Pacific
	// inside one CreateTask error message (see scheduleTimeErrorZone).
	_ "time/tzdata"

	tasks "cloud.google.com/go/cloudtasks/apiv2/cloudtaskspb"

	"github.com/aertje/cloud-tasks-emulator/v2/internal/maybe"
	"github.com/aertje/cloud-tasks-emulator/v2/internal/oidc"
	"github.com/aertje/cloud-tasks-emulator/v2/internal/rest"
	"github.com/aertje/cloud-tasks-emulator/v2/internal/server"

	"github.com/lmittmann/tint"
	"github.com/peterbourgon/ff/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

// arrayFlags used for parsing list of potentially repeated flags e.g. -initial-queue $Q1 -initial-queue $Q2
type arrayFlags []string

func (i *arrayFlags) String() string {
	return strings.Join(*i, ", ")
}

func (i *arrayFlags) Set(value string) error {
	*i = append(*i, value)
	return nil
}

// Creates an initial queue on the emulator
func createInitialQueue(emulatorServer *server.Server, name string) {
	slog.Info("creating initial queue", "queue", name)

	r := regexp.MustCompile("/queues/[A-Za-z0-9-]+$")
	parentName := r.ReplaceAllString(name, "")

	queue := &tasks.Queue{Name: name}
	req := &tasks.CreateQueueRequest{
		Parent: parentName,
		Queue:  queue,
	}

	_, err := emulatorServer.CreateQueue(context.TODO(), req)
	if err != nil {
		panic(err)
	}
}

func main() {
	// The emulator is a development tool run in a terminal, so default to
	// tint's colored, human-readable handler on stderr. Library consumers that
	// import the emulator package configure their own logger instead.
	slog.SetDefault(slog.New(tint.NewTextHandler(os.Stderr, &tint.Options{
		TimeFormat: "2006-01-02 15:04:05.000",
	})))

	var initialQueues arrayFlags

	fs := flag.NewFlagSet("emulator", flag.ExitOnError)

	host := fs.String("host", "localhost", "The host name")
	port := fs.String("port", "8123", "The port")
	restPort := fs.String("rest-port", "", "Port to serve the REST (HTTP/JSON) API on, alongside gRPC on -port; leave empty to disable REST")
	openidIssuer := fs.String("openid-issuer", "", "URL to serve the OpenID configuration on, if required")
	openidSigningKey := fs.String("openid-signing-key", "", "Path to a PEM-encoded RSA private key used to sign OIDC tokens (defaults to a baked-in development key)")
	hardResetOnPurgeQueue := fs.Bool("hard-reset-on-purge-queue", false, "Set to force the 'Purge Queue' call to perform a hard reset of all state (differs from production)")
	insecureSkipTLSVerify := fs.Bool("insecure-skip-tls-verify", false, "Skip TLS certificate verification when dispatching to HTTPS targets (development only, e.g. self-signed certs)")
	appEngineEmulatorHost := fs.String("app-engine-emulator-host", "", "Base URL that App Engine target tasks route to instead of https://<project>.appspot.com (development only, e.g. a local App Engine emulator)")
	appEngineRegionID := fs.String("app-engine-region-id", "", "App Engine region ID (e.g. 'uc' for us-central1) used to emit the regional host format https://<project>.<region>.r.appspot.com that production Cloud Tasks uses; leave empty for the legacy https://<project>.appspot.com format. Ignored when -app-engine-emulator-host is set")

	fs.Var(&initialQueues, "initial-queue", "A queue to create on startup (repeat as required)")

	// Flags may also be set via env vars derived from the flag name, e.g.
	// -openid-issuer <- OPENID_ISSUER, -initial-queue <- INITIAL_QUEUE
	// (comma-separated for multiple). Explicit flags take precedence over env
	// vars.
	if err := ff.Parse(fs, os.Args[1:],
		ff.WithEnvVarNoPrefix(),
		ff.WithEnvVarSplit(","),
	); err != nil {
		panic(err)
	}

	// oidcCfg stays absent unless a flag customizes it, leaving New to default it
	// to oidc.DefaultConfig - the default is resolved in one place, not here.
	var oidcCfg maybe.M[oidc.Config]
	if *openidSigningKey != "" {
		pemBytes, err := os.ReadFile(*openidSigningKey)
		if err != nil {
			panic(fmt.Errorf("reading -openid-signing-key: %w", err))
		}
		cfg, err := oidc.NewConfig(pemBytes)
		if err != nil {
			panic(fmt.Errorf("loading -openid-signing-key: %w", err))
		}
		oidcCfg = maybe.Some(*cfg)
		slog.Info("signing OIDC tokens with custom key", "path", *openidSigningKey)
	}

	// The HTTP servers that run alongside gRPC, each only when its flag asks.
	var httpServers []namedHTTPServer
	if *openidIssuer != "" {
		// ConfigureIssuer publishes JWKS from a concrete config, so it needs the
		// signing key up front; fall back to the default key only when no custom
		// key was supplied.
		base, ok := oidcCfg.Get()
		if !ok {
			base = *oidc.DefaultConfig()
		}
		srv, cfg, err := oidc.ConfigureIssuer(*openidIssuer, base)
		if err != nil {
			panic(err)
		}
		httpServers = append(httpServers, namedHTTPServer{name: "OpenID", srv: srv})
		oidcCfg = maybe.Some(cfg)
		slog.Info("serving OpenID configuration", "issuer", *openidIssuer, "addr", srv.Addr)
	}

	emulatorServer := server.NewServer(server.ServerOptions{
		HardResetOnPurgeQueue: maybe.Some(*hardResetOnPurgeQueue),
		InsecureSkipTLSVerify: maybe.Some(*insecureSkipTLSVerify),
		AppEngineEmulatorHost: maybe.OfNonZero(*appEngineEmulatorHost),
		AppEngineRegionID:     maybe.OfNonZero(*appEngineRegionID),
		OIDC:                  oidcCfg,
	})

	if *restPort != "" {
		handler, err := rest.NewHandler(emulatorServer, slog.Default())
		if err != nil {
			panic(err)
		}
		srv := &http.Server{
			Addr:              net.JoinHostPort(*host, *restPort),
			Handler:           handler,
			ReadHeaderTimeout: restReadHeaderTimeout,
		}
		httpServers = append(httpServers, namedHTTPServer{name: "REST", srv: srv})
		slog.Info("serving REST API", "addr", srv.Addr)
	}

	lis, err := net.Listen("tcp", fmt.Sprintf("%v:%v", *host, *port))
	if err != nil {
		panic(err)
	}

	slog.Info("starting cloud tasks emulator", "host", *host, "port", *port)

	grpcServer := grpc.NewServer()
	tasks.RegisterCloudTasksServer(grpcServer, emulatorServer)

	for _, queueName := range initialQueues {
		createInitialQueue(emulatorServer, queueName)
	}

	if err := serve(grpcServer, lis, httpServers, emulatorServer); err != nil {
		panic(err)
	}
}

// restReadHeaderTimeout bounds how long the REST server waits for a request's
// headers, so a stalled connection cannot hold a goroutine open indefinitely.
const restReadHeaderTimeout = 10 * time.Second

// namedHTTPServer is an HTTP server that runs alongside the gRPC server, with
// the name it is reported under when it fails.
type namedHTTPServer struct {
	name string
	srv  *http.Server
}

// serve runs the gRPC server and the optional HTTP servers (OpenID, REST) until
// one of them exits or a SIGINT/SIGTERM arrives, then shuts the others down
// too. It also stops the emulator engine so no queue or dispatch goroutine
// outlives the process. It returns the first non-nil error from any server.
func serve(grpcServer *grpc.Server, lis net.Listener, httpServers []namedHTTPServer, emulatorServer *server.Server) error {
	// Cancelled on signal, or by any server goroutine returning (via the deferred
	// cancel), so one server stopping brings the others down with it.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var group errgroup.Group

	group.Go(func() error {
		defer cancel()
		if err := grpcServer.Serve(lis); err != nil {
			return fmt.Errorf("gRPC server: %w", err)
		}
		return nil
	})

	for _, s := range httpServers {
		group.Go(func() error {
			defer cancel()
			if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("%s server: %w", s.name, err)
			}
			return nil
		})
	}

	// Shutdown watcher: wakes on the first server exit or signal and stops the
	// rest, so group.Wait can return.
	group.Go(func() error {
		<-ctx.Done()
		slog.Info("shutting down cloud tasks emulator")
		// Stop accepting requests on every transport and let in-flight ones
		// drain first, then tear down the engine so its queue and dispatch
		// goroutines don't outlive us.
		grpcServer.GracefulStop()
		var shutdownErrs []error
		for _, s := range httpServers {
			if err := s.srv.Shutdown(context.Background()); err != nil {
				shutdownErrs = append(shutdownErrs, fmt.Errorf("%s server shutdown: %w", s.name, err))
			}
		}
		emulatorServer.Stop()
		if err := errors.Join(shutdownErrs...); err != nil {
			return err
		}
		slog.Info("cloud tasks emulator stopped")
		return nil
	})

	return group.Wait()
}
