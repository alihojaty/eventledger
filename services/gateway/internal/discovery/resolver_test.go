package discovery

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/resolver"
)

type recordingClientConn struct {
	resolver.ClientConn
	mu     sync.Mutex
	states []resolver.State
}

func (c *recordingClientConn) UpdateState(s resolver.State) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.states = append(c.states, s)
	return nil
}

func (c *recordingClientConn) lastAddrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, a := range c.states[len(c.states)-1].Addresses {
		out = append(out, a.Addr)
	}
	sort.Strings(out)
	return out
}

type fakeDNS struct {
	tasks    []string
	tasksErr error
	service  []string
}

func (f *fakeDNS) lookup(_ context.Context, host string) ([]string, error) {
	if host == "tasks.publisher" {
		return f.tasks, f.tasksErr
	}
	return f.service, nil
}

func newTestResolver(dns *fakeDNS, cc resolver.ClientConn) *swarmDNSResolver {
	ctx, cancel := context.WithCancel(context.Background())
	_ = cancel
	return &swarmDNSResolver{
		host: "publisher", tlsServerName: "publisher", port: "50051", cc: cc,
		refreshInterval: time.Second, retireGrace: 15 * time.Second,
		ctx: ctx, cancel: cancel, resolveNowCh: make(chan struct{}, 1),
		knownIPs: make(map[string]time.Time), lookupHost: dns.lookup,
	}
}

// Low-severity audit finding: when tasks.<service> failed transiently the resolver fell back to
// the plain service name and mixed its address (a Swarm VIP) into the set of task IPs.
func TestResolver_DoesNotMixServiceVIPIntoKnownTaskIPs(t *testing.T) {
	dns := &fakeDNS{tasks: []string{"10.0.0.5", "10.0.0.6"}, service: []string{"10.0.0.2"}}
	cc := &recordingClientConn{}
	r := newTestResolver(dns, cc)

	r.resolve(true)
	if got := cc.lastAddrs(); len(got) != 2 || got[0] != "10.0.0.5:50051" || got[1] != "10.0.0.6:50051" {
		t.Fatalf("initial task IPs: got %v", got)
	}

	dns.tasks, dns.tasksErr = nil, errors.New("temporary DNS failure")
	r.resolve(true)
	if got := cc.lastAddrs(); len(got) != 2 || got[0] != "10.0.0.5:50051" || got[1] != "10.0.0.6:50051" {
		t.Fatalf("after a per-task lookup failure the VIP must not be mixed in: got %v", got)
	}
}

func TestResolver_UsesServiceNameWhenNoTaskIPsAreKnown(t *testing.T) {
	dns := &fakeDNS{tasksErr: errors.New("no such host"), service: []string{"192.168.1.10"}}
	cc := &recordingClientConn{}
	r := newTestResolver(dns, cc)

	r.resolve(true)
	if got := cc.lastAddrs(); len(got) != 1 || got[0] != "192.168.1.10:50051" {
		t.Fatalf("outside Swarm the plain service name must be used: got %v", got)
	}
}
