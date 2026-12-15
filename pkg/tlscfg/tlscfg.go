// Package tlscfg builds TLS configurations from PEM files issued by the deployment's private CA
// (see GenerateBundle / pkg/cmd/certgen).
//
// There is deliberately no fallback: earlier versions derived the CA private key from a seed that
// was hardcoded in this repository, which let anyone mint valid client or server certificates.
// Every TLS endpoint now requires explicit certificate files.
package tlscfg

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc/credentials"
)

// PublisherServerName is the TLS server name the gateway expects from the publisher certificate.
const PublisherServerName = "publisher"

// ErrMissingFiles is returned when not all certificate files required for a TLS endpoint are set.
var ErrMissingFiles = errors.New("TLS_CERT_FILE, TLS_KEY_FILE and TLS_CA_FILE must all be provided")

func requireFiles(files ...string) error {
	for _, f := range files {
		if f == "" {
			return ErrMissingFiles
		}
	}
	return nil
}

func loadCAPool(caFile string) (*x509.CertPool, error) {
	caBytes, err := os.ReadFile(caFile) //nolint:gosec // path comes from operator configuration
	if err != nil {
		return nil, fmt.Errorf("failed to read CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("CA file %s contains no PEM certificate", caFile)
	}
	return pool, nil
}

// MutualServerConfig returns a TLS 1.3 server config that only accepts clients presenting a
// certificate (with the clientAuth extended key usage) issued by the CA in caFile.
func MutualServerConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	if err := requireFiles(certFile, keyFile, caFile); err != nil {
		return nil, err
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load x509 key pair: %w", err)
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}, nil
}

// MutualClientConfig returns a TLS 1.3 client config presenting certFile/keyFile and trusting only
// the CA in caFile, verifying that the server certificate is valid for serverName.
func MutualClientConfig(certFile, keyFile, caFile, serverName string) (*tls.Config, error) {
	if err := requireFiles(certFile, keyFile, caFile); err != nil {
		return nil, err
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load x509 key pair: %w", err)
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
		ServerName:   serverName,
	}, nil
}

// ServerTransportCredentials returns mTLS gRPC server credentials for the publisher.
func ServerTransportCredentials(certFile, keyFile, caFile string) (credentials.TransportCredentials, error) {
	cfg, err := MutualServerConfig(certFile, keyFile, caFile)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

// ClientTransportCredentials returns mTLS gRPC client credentials for the gateway.
func ClientTransportCredentials(certFile, keyFile, caFile string) (credentials.TransportCredentials, error) {
	cfg, err := MutualClientConfig(certFile, keyFile, caFile, PublisherServerName)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

// HTTPSServerConfig returns a TLS config for a public HTTPS endpoint (no client certificates).
func HTTPSServerConfig(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" || keyFile == "" {
		return nil, errors.New("both a certificate file and a key file are required for HTTPS")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load HTTPS key pair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
	}, nil
}

// ClientTrustConfig returns a TLS client config that trusts the CA in caFile (used by internal
// HTTPS clients such as the dashboard or the load generator).
func ClientTrustConfig(caFile string) (*tls.Config, error) {
	if caFile == "" {
		return nil, errors.New("a CA file is required")
	}
	pool, err := loadCAPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}, nil
}
