package tlscfg

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func generateTestBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := GenerateBundle(dir, BundleOptions{GatewayHosts: []string{"deposits.example.com"}}); err != nil {
		t.Fatalf("GenerateBundle: %v", err)
	}
	return dir
}

// handshake runs a TLS handshake between serverCfg and clientCfg over an in-memory pipe.
func handshake(t *testing.T, serverCfg, clientCfg *tls.Config) error {
	t.Helper()
	srvConn, cliConn := net.Pipe()
	srvErr := make(chan error, 1)
	go func() {
		s := tls.Server(srvConn, serverCfg)
		_ = s.SetDeadline(time.Now().Add(5 * time.Second))
		err := s.Handshake()
		if err == nil {
			// Under TLS 1.3 the server verifies the client certificate after the client finishes;
			// reading application data surfaces that verdict to the client side as well.
			_, err = s.Write([]byte("ok"))
		}
		// Close the raw pipe: a TLS close_notify would block on the synchronous net.Pipe.
		_ = srvConn.Close()
		srvErr <- err
	}()
	c := tls.Client(cliConn, clientCfg)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	cliErr := c.Handshake()
	if cliErr == nil {
		buf := make([]byte, 2)
		_, cliErr = io.ReadFull(c, buf)
	}
	_ = cliConn.Close()
	if err := <-srvErr; err != nil {
		return err
	}
	return cliErr
}

func TestMTLS_RequiresCertificateFiles(t *testing.T) {
	if _, err := ServerTransportCredentials("", "", ""); !errors.Is(err, ErrMissingFiles) {
		t.Fatalf("server credentials without files: expected ErrMissingFiles, got %v", err)
	}
	if _, err := ClientTransportCredentials("", "", ""); !errors.Is(err, ErrMissingFiles) {
		t.Fatalf("client credentials without files: expected ErrMissingFiles, got %v", err)
	}
}

func TestMTLS_HandshakeWithIssuedCertificates(t *testing.T) {
	dir := generateTestBundle(t)
	p := func(name string) string { return filepath.Join(dir, name) }

	serverCfg, err := MutualServerConfig(p(FilePublisherCert), p(FilePublisherKey), p(FileCACert))
	if err != nil {
		t.Fatalf("MutualServerConfig: %v", err)
	}
	clientCfg, err := MutualClientConfig(p(FileGatewayClientCert), p(FileGatewayClientKey), p(FileCACert), PublisherServerName)
	if err != nil {
		t.Fatalf("MutualClientConfig: %v", err)
	}
	if err := handshake(t, serverCfg, clientCfg); err != nil {
		t.Fatalf("expected mTLS handshake to succeed, got %v", err)
	}

	if creds, err := ServerTransportCredentials(p(FilePublisherCert), p(FilePublisherKey), p(FileCACert)); err != nil || creds.Info().SecurityProtocol != "tls" {
		t.Fatalf("ServerTransportCredentials: %v", err)
	}
}

func TestMTLS_RejectsClientWithoutCertificate(t *testing.T) {
	dir := generateTestBundle(t)
	p := func(name string) string { return filepath.Join(dir, name) }

	serverCfg, _ := MutualServerConfig(p(FilePublisherCert), p(FilePublisherKey), p(FileCACert))
	trustOnly, err := ClientTrustConfig(p(FileCACert))
	if err != nil {
		t.Fatalf("ClientTrustConfig: %v", err)
	}
	trustOnly.ServerName = PublisherServerName
	trustOnly.MinVersion = tls.VersionTLS13
	if err := handshake(t, serverCfg, trustOnly); err == nil {
		t.Fatal("expected handshake without a client certificate to fail")
	}
}

func TestMTLS_RejectsCertificateFromAnotherCA(t *testing.T) {
	dir := generateTestBundle(t)
	rogue := generateTestBundle(t)
	p := func(d, name string) string { return filepath.Join(d, name) }

	serverCfg, _ := MutualServerConfig(p(dir, FilePublisherCert), p(dir, FilePublisherKey), p(dir, FileCACert))
	rogueClient, err := MutualClientConfig(p(rogue, FileGatewayClientCert), p(rogue, FileGatewayClientKey), p(dir, FileCACert), PublisherServerName)
	if err != nil {
		t.Fatalf("MutualClientConfig: %v", err)
	}
	if err := handshake(t, serverCfg, rogueClient); err == nil {
		t.Fatal("expected a client certificate from a different CA to be rejected")
	}
}

func TestMTLS_ServerCertificateCannotActAsClient(t *testing.T) {
	dir := generateTestBundle(t)
	p := func(name string) string { return filepath.Join(dir, name) }

	serverCfg, _ := MutualServerConfig(p(FilePublisherCert), p(FilePublisherKey), p(FileCACert))
	// The publisher's own certificate only carries the serverAuth usage.
	misuse, err := MutualClientConfig(p(FilePostgresCert), p(FilePostgresKey), p(FileCACert), PublisherServerName)
	if err != nil {
		t.Fatalf("MutualClientConfig: %v", err)
	}
	if err := handshake(t, serverCfg, misuse); err == nil {
		t.Fatal("expected a serverAuth-only certificate to be rejected as a client certificate")
	}
}

func TestHTTPS_GatewayCertificateCoversConfiguredHosts(t *testing.T) {
	dir := generateTestBundle(t)
	p := func(name string) string { return filepath.Join(dir, name) }

	serverCfg, err := HTTPSServerConfig(p(FileGatewayHTTPSCert), p(FileGatewayHTTPSKey))
	if err != nil {
		t.Fatalf("HTTPSServerConfig: %v", err)
	}
	for _, host := range []string{"gateway", "localhost", "deposits.example.com"} {
		clientCfg, _ := ClientTrustConfig(p(FileCACert))
		clientCfg.ServerName = host
		if err := handshake(t, serverCfg, clientCfg); err != nil {
			t.Errorf("HTTPS handshake for %q failed: %v", host, err)
		}
	}
}

func TestGenerateBundle_IsIdempotentAndKeepsKeysPrivate(t *testing.T) {
	dir := generateTestBundle(t)
	before, _ := os.ReadFile(filepath.Join(dir, FileCACert))
	if err := GenerateBundle(dir, BundleOptions{}); err != nil {
		t.Fatalf("second GenerateBundle: %v", err)
	}
	after, _ := os.ReadFile(filepath.Join(dir, FileCACert))
	if string(before) != string(after) {
		t.Fatal("re-running GenerateBundle without Force must keep the existing CA")
	}
	for _, key := range []string{FileCAKey, FilePublisherKey, FileGatewayClientKey, FileGatewayHTTPSKey, FilePostgresKey} {
		info, err := os.Stat(filepath.Join(dir, key))
		if err != nil {
			t.Fatalf("stat %s: %v", key, err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("%s must be mode 0600, got %v", key, info.Mode().Perm())
		}
	}
}
