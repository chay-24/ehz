// Package session opens a scoped Kafka session for an environment: it resolves
// the Strimzi cluster, establishes oc port-forward tunnels to its bootstrap
// service and broker pods, runs admin or consumer operations through them, and
// tears everything down afterwards.
package session

import (
	"context"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/chay-24/ehz/config"
	"github.com/chay-24/ehz/kafka"
	"github.com/chay-24/ehz/openshift"
)

// WithAdmin opens the session's tunnels, creates a kadm admin client, and
// calls fn. The client and tunnels are torn down when fn returns.
func WithAdmin(ctx context.Context, env *config.Environment, fn func(*kadm.Client) error) error {
	t, err := openTunnels(ctx, env)
	if err != nil {
		return err
	}
	defer t.close()

	admin, cl, err := kafka.NewAdminClient(t.seed, t.resolve)
	if err != nil {
		return err
	}
	defer cl.Close()

	return fn(admin)
}

// WithConsumer opens the session's tunnels, creates a kgo consumer client with
// the provided options, and calls fn. The client and tunnels are torn down
// when fn returns.
func WithConsumer(ctx context.Context, env *config.Environment, opts []kgo.Opt, fn func(*kgo.Client) error) error {
	t, err := openTunnels(ctx, env)
	if err != nil {
		return err
	}
	defer t.close()

	cl, err := kafka.NewConsumerClient(t.seed, t.resolve, opts...)
	if err != nil {
		return err
	}
	defer cl.Close()

	return fn(cl)
}

// resolveKafkaCluster returns the Strimzi Kafka CR name for the environment.
// If KafkaCluster is set in the config it is used directly; otherwise the
// first Kafka CR in the namespace is discovered via 'oc'.
func resolveKafkaCluster(ctx context.Context, env *config.Environment) (string, error) {
	if env.KafkaCluster != "" {
		return env.KafkaCluster, nil
	}

	out, err := openshift.Run(ctx, env.Cluster, env.Namespace,
		"get", openshift.ResourceKafka,
		"-o", "jsonpath={.items[0].metadata.name}",
	)
	if err != nil {
		return "", fmt.Errorf("detecting Kafka cluster name: %w", err)
	}

	name := strings.TrimSpace(string(out))
	if name == "" {
		return "", fmt.Errorf(
			"no Kafka CR found in namespace %q — set kafka-cluster in ~/.ehz/config.yaml",
			env.Namespace,
		)
	}

	return name, nil
}
