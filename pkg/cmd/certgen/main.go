// Command certgen creates the private CA and leaf certificates used by the stack:
// publisher gRPC server, gateway gRPC client, public gateway HTTPS and Postgres server.
//
//	go run ./pkg/cmd/certgen -out .secrets/tls [-gateway-hosts deposits.example.com] [-force]
//
// Existing files are kept unless -force is given. ca.key must stay on the operator's machine.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/alihojaty/reliable-deposit-processor/pkg/tlscfg"
)

func main() {
	out := flag.String("out", ".secrets/tls", "output directory")
	hosts := flag.String("gateway-hosts", "", "comma-separated extra DNS names/IPs for the public gateway certificate")
	force := flag.Bool("force", false, "regenerate the CA and every certificate")
	flag.Parse()

	var extra []string
	for _, h := range strings.Split(*hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			extra = append(extra, h)
		}
	}

	if err := tlscfg.GenerateBundle(*out, tlscfg.BundleOptions{GatewayHosts: extra, Force: *force}); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "certgen: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("==> TLS bundle ready in %s\n", *out)
}
