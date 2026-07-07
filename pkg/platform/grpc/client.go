package grpc

import (
	"crypto/tls"
	"errors"
	"fmt"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// ClientConfig configures a single outbound gRPC client connection to another
// service.
type ClientConfig struct {
	// Target is the dial address, e.g. "users:50051" or "localhost:50051".
	// Required.
	Target string
	// TLS, when non-nil, is used for transport security. When nil the
	// connection uses insecure credentials (trusted mesh / localhost).
	TLS *tls.Config
	// DialOptions are appended after the defaults (OTel stats handler,
	// transport credentials), letting the caller add keepalive or
	// service-config overrides.
	DialOptions []grpclib.DialOption
}

// NewClient dials Target and returns a client connection instrumented with OTel
// context propagation. The connection dials lazily, so a currently-unreachable
// peer does not fail this call.
func NewClient(cfg ClientConfig) (*grpclib.ClientConn, error) {
	if cfg.Target == "" {
		return nil, errors.New("grpc: client target is required")
	}

	var creds credentials.TransportCredentials
	if cfg.TLS != nil {
		creds = credentials.NewTLS(cfg.TLS)
	} else {
		creds = insecure.NewCredentials()
	}

	opts := append([]grpclib.DialOption{
		grpclib.WithTransportCredentials(creds),
		grpclib.WithStatsHandler(otelgrpc.NewClientHandler()),
	}, cfg.DialOptions...)

	conn, err := grpclib.NewClient(cfg.Target, opts...)
	if err != nil {
		return nil, fmt.Errorf("grpc: create client for %q: %w", cfg.Target, err)
	}
	return conn, nil
}

// ClientsConfig maps a logical service name to its client configuration.
type ClientsConfig map[string]ClientConfig

// Clients is a registry of named outbound gRPC connections to other services.
// The zero value is not usable; construct it with NewClients.
type Clients struct {
	conns map[string]*grpclib.ClientConn
}

// NewClients dials every configured service. On any failure it closes the
// connections already opened and returns the error.
func NewClients(cfg ClientsConfig) (*Clients, error) {
	c := &Clients{conns: make(map[string]*grpclib.ClientConn, len(cfg))}
	for name, cc := range cfg {
		conn, err := NewClient(cc)
		if err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("grpc: dial %q: %w", name, err)
		}
		c.conns[name] = conn
	}
	return c, nil
}

// Get returns the connection registered for name, or nil if none is configured.
func (c *Clients) Get(name string) *grpclib.ClientConn {
	return c.conns[name]
}

// Close closes all connections, joining any errors.
func (c *Clients) Close() error {
	var errs []error
	for name, conn := range c.conns {
		if err := conn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("grpc: close %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
