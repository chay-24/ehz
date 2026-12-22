package session

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/chay-24/ehz/config"
	"github.com/chay-24/ehz/openshift"
)

// bootstrapPort is the Strimzi plain internal listener port.
const bootstrapPort = 9092

// tunnels holds the port-forwards for one session: one to the bootstrap
// service for the first metadata request, then one per broker pod.
//
// A port-forward to a Service pins every connection to a single backing pod,
// so routing all broker traffic through the bootstrap tunnel would reach only
// one broker, and fetches for partitions led by any other broker would fail.
// Instead each broker address advertised in metadata gets a tunnel to its own
// pod, opened the first time the client dials that broker.
type tunnels struct {
	ctx  context.Context
	env  *config.Environment
	seed string // local address of the bootstrap tunnel

	mu      sync.Mutex
	brokers map[string]string // advertised host:port -> local 127.0.0.1:port
	closers []func()
}

// openTunnels resolves the Kafka cluster and starts the bootstrap tunnel.
// The caller must call close() when done.
func openTunnels(ctx context.Context, env *config.Environment) (*tunnels, error) {
	clusterName, err := resolveKafkaCluster(ctx, env)
	if err != nil {
		return nil, err
	}

	service := "svc/" + clusterName + "-kafka-bootstrap"

	localPort, cancel, err := openshift.PortForward(ctx, env.Cluster, env.Namespace, service, bootstrapPort)
	if err != nil {
		return nil, fmt.Errorf("port-forward to %s: %w", service, err)
	}

	return &tunnels{
		ctx:     ctx,
		env:     env,
		seed:    fmt.Sprintf("127.0.0.1:%d", localPort),
		brokers: map[string]string{},
		closers: []func(){cancel},
	}, nil
}

// resolve implements kafka.Resolver. The seed address goes to the bootstrap
// tunnel; any other address is a broker from metadata and gets a tunnel to
// its pod, started on first use and reused after that.
func (t *tunnels) resolve(_ context.Context, addr string) (string, error) {
	if addr == t.seed {
		return addr, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if local, ok := t.brokers[addr]; ok {
		return local, nil
	}

	pod, port, err := brokerPod(addr)
	if err != nil {
		return "", err
	}

	// The tunnel must live as long as the session, not just this dial, so it
	// is started with the session context rather than the dial context.
	localPort, cancel, err := openshift.PortForward(t.ctx, t.env.Cluster, t.env.Namespace, "pod/"+pod, port)
	if err != nil {
		return "", fmt.Errorf("port-forward to broker %s: %w", addr, err)
	}

	local := fmt.Sprintf("127.0.0.1:%d", localPort)
	t.brokers[addr] = local
	t.closers = append(t.closers, cancel)

	return local, nil
}

// close stops every tunnel opened in this session.
func (t *tunnels) close() {
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, c := range t.closers {
		c()
	}

	t.closers = nil
}

// brokerPod derives the broker pod name and port from an advertised broker
// address. Strimzi advertises internal listeners as
// <pod>.<cluster>-kafka-brokers.<namespace>.svc[.cluster.local]:<port>, so the
// pod name is the first DNS label.
func brokerPod(addr string) (pod string, port int, err error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("parsing broker address %q: %w", addr, err)
	}

	port, err = strconv.Atoi(portStr)
	if err != nil {
		return "", 0, fmt.Errorf("parsing broker port in %q: %w", addr, err)
	}

	if net.ParseIP(host) != nil {
		return "", 0, fmt.Errorf(
			"broker %s is advertised by IP address; ehz needs the Strimzi pod DNS name to find its pod",
			addr,
		)
	}

	pod, _, _ = strings.Cut(host, ".")

	return pod, port, nil
}
