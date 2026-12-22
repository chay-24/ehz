package get

import (
	"context"
	"fmt"
	"os"
	"sort"

	"github.com/joewhite86/cli"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/chay-24/ehz/cmd/shared"
	"github.com/chay-24/ehz/config"
	"github.com/chay-24/ehz/session"
)

func groupsCmd() cli.Command {
	return cli.Command{
		Name:  "groups",
		Short: "List consumer groups and their state, or only those reading a topic with --topic.",
		Flags: []cli.Flag{shared.TopicFilterFlag, shared.OutputFlag},
		Run: func(ctx context.Context, params cli.Params) error {
			cfg, env, err := shared.LoadEnv()
			if err != nil {
				return err
			}

			asJSON := shared.OutputFormat(params) == "json"

			if topic, _ := params["topic"].(string); topic != "" {
				return listTopicGroups(ctx, cfg, env, topic, asJSON)
			}

			return listGroups(ctx, cfg, env, asJSON)
		},
	}
}

// listGroups prints every consumer group with its state and member count.
func listGroups(ctx context.Context, cfg *config.Config, env *config.Environment, asJSON bool) error {
	type row struct {
		Group   string `json:"group"`
		State   string `json:"state"`
		Members int    `json:"members"`
	}

	var rows []row

	err := session.WithAdmin(ctx, env, func(admin *kadm.Client) error {
		groups, err := admin.DescribeGroups(ctx)
		if err != nil {
			return fmt.Errorf("listing consumer groups: %w", err)
		}

		for _, g := range groups.Sorted() {
			rows = append(rows, row{
				Group:   g.Group,
				State:   g.State,
				Members: len(g.Members),
			})
		}

		return nil
	})
	if err != nil {
		return err
	}

	sort.Slice(rows, func(i, j int) bool { return rows[i].Group < rows[j].Group })

	if asJSON {
		return shared.PrintJSON(rows)
	}

	fmt.Printf("\nConsumer groups in %s / %s\n\n", cfg.Current, env.Namespace)
	fmt.Printf("  %-50s  %-12s  %7s\n", "GROUP", "STATE", "MEMBERS")
	fmt.Printf("  %-50s  %-12s  %7s\n", shared.Dashes(50), shared.Dashes(12), shared.Dashes(7))
	for _, r := range rows {
		fmt.Printf("  %-50s  %-12s  %7d\n", r.Group, r.State, r.Members)
	}

	fmt.Printf("\n%d group(s)\n", len(rows))

	return nil
}

// listTopicGroups prints the consumer groups that read topic — those with
// committed offsets on it or members assigned its partitions — with each
// group's lag on that topic.
func listTopicGroups(ctx context.Context, cfg *config.Config, env *config.Environment, topic string, asJSON bool) error {
	type row struct {
		Group      string `json:"group"`
		State      string `json:"state"`
		Members    int    `json:"members"`    // members assigned partitions of the topic
		Partitions int    `json:"partitions"` // partitions of the topic the group tracks
		Lag        int64  `json:"lag"`
	}

	rows := []row{}

	err := session.WithAdmin(ctx, env, func(admin *kadm.Client) error {
		// With no group names, Lag covers every group in the cluster.
		lags, err := admin.Lag(ctx)
		if err != nil {
			return fmt.Errorf("fetching consumer group lag: %w", err)
		}

		for _, l := range lags.Sorted() {
			if err := l.Error(); err != nil {
				fmt.Fprintf(os.Stderr, "warning: skipping group %s: %v\n", l.Group, err)

				continue
			}

			parts, ok := l.Lag[topic]
			if !ok {
				continue
			}

			r := row{Group: l.Group, State: l.State, Partitions: len(parts)}

			for _, p := range parts {
				if p.Lag > 0 {
					r.Lag += p.Lag
				}
			}

			for i := range l.Members {
				if len(shared.AssignedPartitions(&l.Members[i], topic)) > 0 {
					r.Members++
				}
			}

			rows = append(rows, r)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if asJSON {
		return shared.PrintJSON(rows)
	}

	fmt.Printf("\nConsumer groups reading %s in %s / %s\n\n", topic, cfg.Current, env.Namespace)

	if len(rows) == 0 {
		fmt.Printf("No consumer group has offsets or assignments for topic %q.\n", topic)
		fmt.Println("Check the topic name with 'ehz get topics'.")

		return nil
	}

	fmt.Printf("  %-50s  %-12s  %7s  %10s  %10s\n", "GROUP", "STATE", "MEMBERS", "PARTITIONS", "LAG")
	fmt.Printf("  %-50s  %-12s  %7s  %10s  %10s\n",
		shared.Dashes(50), shared.Dashes(12), shared.Dashes(7), shared.Dashes(10), shared.Dashes(10))
	for _, r := range rows {
		fmt.Printf("  %-50s  %-12s  %7d  %10d  %10d\n", r.Group, r.State, r.Members, r.Partitions, r.Lag)
	}

	fmt.Printf("\n%d group(s)\n", len(rows))

	return nil
}
