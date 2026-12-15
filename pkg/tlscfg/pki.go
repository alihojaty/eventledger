package tlscfg

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Bundle file names written by GenerateBundle. ca.key never leaves the operator's machine.
const (
	FileCACert            = "ca.crt"
	FileCAKey             = "ca.key"
	FilePublisherCert     = "publisher.crt"
	FilePublisherKey      = "publisher.key"
	FileGatewayClientCert = "gateway-client.crt"
	FileGatewayClientKey  = "gateway-client.key"
	FileGatewayHTTPSCert  = "gateway-https.crt"
	FileGatewayHTTPSKey   = "gateway-https.key"
	FilePostgresCert      = "postgres.crt"
	FilePostgresKey       = "postgres.key"
)

// BundleOptions controls GenerateBundle.
type BundleOptions struct {
	// GatewayHosts are extra DNS names / IPs for the public gateway HTTPS certificate.
	GatewayHosts []string
	// LeafValidity defaults to two years; CAValidity defaults to five years.
	LeafValidity time.Duration
	CAValidity   time.Duration
	// Force regenerates every file, including the CA (invalidates all issued certificates).
	Force bool
	Now   func() time.Time
}

type leafSpec struct {
	cn       string
	certFile string
	keyFile  string
	usage    x509.ExtKeyUsage
	hosts    []string
}

// GenerateBundle creates a private CA plus the leaf certificates used by the stack in dir:
// the publisher gRPC server, the gateway gRPC client, the public gateway HTTPS endpoint and the
// Postgres server. Existing files are kept unless opts.Force is set, so re-running is safe.
func GenerateBundle(dir string, opts BundleOptions) error {
	if opts.LeafValidity <= 0 {
		opts.LeafValidity = 2 * 365 * 24 * time.Hour
	}
	if opts.CAValidity <= 0 {
		opts.CAValidity = 5 * 365 * 24 * time.Hour
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("creating %s: %w", dir, err)
	}

	caCertPath := filepath.Join(dir, FileCACert)
	caKeyPath := filepath.Join(dir, FileCAKey)
	caMissing := !fileExists(caCertPath) || !fileExists(caKeyPath)
	if opts.Force || caMissing {
		if err := writeCA(caCertPath, caKeyPath, opts); err != nil {
			return err
		}
		opts.Force = true // a new CA invalidates every existing leaf
	}
	caCert, caKey, err := loadCA(caCertPath, caKeyPath)
	if err != nil {
		return err
	}

	leaves := []leafSpec{
		{
			cn: "publisher", certFile: FilePublisherCert, keyFile: FilePublisherKey,
			usage: x509.ExtKeyUsageServerAuth,
			hosts: []string{PublisherServerName, "tasks.publisher", "deposit_publisher", "tasks.deposit_publisher", "localhost", "127.0.0.1", "::1"},
		},
		{
			cn: "gateway", certFile: FileGatewayClientCert, keyFile: FileGatewayClientKey,
			usage: x509.ExtKeyUsageClientAuth,
		},
		{
			cn: "gateway", certFile: FileGatewayHTTPSCert, keyFile: FileGatewayHTTPSKey,
			usage: x509.ExtKeyUsageServerAuth,
			hosts: append([]string{"gateway", "tasks.gateway", "deposit_gateway", "localhost", "127.0.0.1", "::1"}, opts.GatewayHosts...),
		},
		{
			cn: "postgres", certFile: FilePostgresCert, keyFile: FilePostgresKey,
			usage: x509.ExtKeyUsageServerAuth,
			hosts: []string{"postgres", "tasks.postgres", "deposit_postgres", "localhost", "127.0.0.1", "::1"},
		},
	}
	for _, l := range leaves {
		certPath := filepath.Join(dir, l.certFile)
		keyPath := filepath.Join(dir, l.keyFile)
		if !opts.Force && fileExists(certPath) && fileExists(keyPath) {
			continue
		}
		if err := writeLeaf(certPath, keyPath, caCert, caKey, l, opts); err != nil {
			return err
		}
	}
	return nil
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Size() > 0
}

func randomSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
}

func writeCA(certPath, keyPath string, opts BundleOptions) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}
	now := opts.Now()
	tpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{Organization: []string{"Reliable Deposit Processor"}, CommonName: "EventLedger Internal CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(opts.CAValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	if err != nil {
		return err
	}
	return writePair(certPath, keyPath, der, key)
}

func writeLeaf(certPath, keyPath string, caCert *x509.Certificate, caKey crypto.Signer, l leafSpec, opts BundleOptions) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}
	now := opts.Now()
	tpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{Organization: []string{"Reliable Deposit Processor"}, CommonName: l.cn},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(opts.LeafValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{l.usage},
	}
	for _, h := range l.hosts {
		if ip := net.ParseIP(h); ip != nil {
			tpl.IPAddresses = append(tpl.IPAddresses, ip)
		} else if h != "" {
			tpl.DNSNames = append(tpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, caCert, key.Public(), caKey)
	if err != nil {
		return err
	}
	return writePair(certPath, keyPath, der, key)
}

func writePair(certPath, keyPath string, der []byte, key *ecdsa.PrivateKey) error {
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		return err
	}
	return os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644) //nolint:gosec // certificates are public
}

func loadCA(certPath, keyPath string) (*x509.Certificate, crypto.Signer, error) {
	certPEM, err := os.ReadFile(certPath) //nolint:gosec // path is derived from the operator's output directory
	if err != nil {
		return nil, nil, err
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil, nil, errors.New("invalid CA certificate PEM")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := os.ReadFile(keyPath) //nolint:gosec // path is derived from the operator's output directory
	if err != nil {
		return nil, nil, err
	}
	keyBlock, _ := pem.Decode(keyPEM)
	if keyBlock == nil {
		return nil, nil, errors.New("invalid CA key PEM")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	if err != nil {
		return nil, nil, err
	}
	signer, ok := parsed.(crypto.Signer)
	if !ok {
		return nil, nil, errors.New("CA key is not a signing key")
	}
	return cert, signer, nil
}
