// Package service is the canonical catalog of platform services: the single
// source of truth for logical service names and their standard ports. It is
// imported by both the service that binds a port and the services that dial it,
// so the two views cannot drift apart.
//
// Ports are stable platform metadata and live here. The host is
// environment-specific (localhost in dev, a DNS/service name in prod) and is
// supplied by the caller, keeping this package free of any environment config.
package service

import (
	"net"
	"strconv"
)

// Name is a logical service identifier shared across the platform.
type Name string

const (
	Auth          Name = "auth"
	BankAdminUser Name = "bank-admin-user"
)

// Endpoint is the canonical addressing metadata for a service.
type Endpoint struct {
	Name     Name
	GRPCPort int
	HTTPPort int // grpc-gateway REST port; 0 when the service has no gateway.
}

// Registry is the single source of truth for platform services. Add an entry
// here when a new service joins the platform.
var Registry = map[Name]Endpoint{
	Auth:          {Name: Auth, GRPCPort: 50051, HTTPPort: 8081},
	BankAdminUser: {Name: BankAdminUser, GRPCPort: 50052, HTTPPort: 8082},
}

// Lookup returns the endpoint registered for name.
func Lookup(name Name) (Endpoint, bool) {
	e, ok := Registry[name]
	return e, ok
}

// GRPCTarget joins an environment-supplied host with the service's standard
// gRPC port for dialing, e.g. GRPCTarget("localhost") -> "localhost:50051".
func (e Endpoint) GRPCTarget(host string) string {
	return net.JoinHostPort(host, strconv.Itoa(e.GRPCPort))
}

// HTTPTarget joins host with the standard gateway port. It returns "" when the
// service has no gateway (HTTPPort == 0).
func (e Endpoint) HTTPTarget(host string) string {
	if e.HTTPPort == 0 {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(e.HTTPPort))
}

// GRPCListenAddr returns the ":port" bind address a service uses for its own
// gRPC server, e.g. ":50051".
func (e Endpoint) GRPCListenAddr() string {
	return ":" + strconv.Itoa(e.GRPCPort)
}

// HTTPListenAddr returns the ":port" bind address for the gateway, or "" when
// the service has no gateway.
func (e Endpoint) HTTPListenAddr() string {
	if e.HTTPPort == 0 {
		return ""
	}
	return ":" + strconv.Itoa(e.HTTPPort)
}
