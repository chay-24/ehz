package describe

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/joewhite86/cli"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/chay-24/ehz/cmd/shared"
	"github.com/chay-24/ehz/session"
)

func groupCmd() cli.Command {
	return cli.Command{
		Name:  "group",
		Short: "Show per-partition committed offsets, lag, and member assignments for a consumer group.",
		Args: []cli.Arg{
			{Name: "group", Description: "Consumer group name", Required: true},
		},
		Flags: []cli.Flag{shared.TopicFilterFlag, shared.OutputFlag},
		Run: func(ctx context.Context, params cli.Params) error {
			groupName, _ := params["group"].(string)
			topic, _ := params["topic"].(string)

			_, env, err := shared.LoadEnv()
			if err != nil {
				return err
			}

			type partitionLag struct {
				Topic           string `json:"topic"`
				Partition       int32  `json:"partition"`
				CommittedOffset int64  `json:"committedOffset"` // -1 if nothing committed yet
				EndOffset       int64  `json:"endOffset"`
				Lag             int64  `json:"lag"` // -1 if it could not be calculated
				Member          string `json:"member,omitempty"`
				Error           string `json:"error,omitempty"`
			}

			type memberAssignment struct {
				Member   string             `json:"member"`
				ClientID string             `json:"clientId"`
				Host     string             `json:"host"`
				Assigned map[string][]int32 `json:"assigned"`
			}

			type groupDetail struct {
				Group       string             `json:"group"`
				Topic       string             `json:"topic,omitempty"`
				State       string             `json:"state"`
				Members     int                `json:"members"`
				TotalLag    int64              `json:"totalLag"`
				Partitions  []partitionLag     `json:"partitions"`
				Assignments []memberAssignment `json:"assignments"`
			}

			detail := groupDetail{
				Group:       groupName,
				Topic:       topic,
				Partitions:  []partitionLag{},
				Assignments: []memberAssignment{},
			}

			err = session.WithAdmin(ctx, env, func(admin *kadm.Client) error {
				lags, err := admin.Lag(ctx, groupName)
				if err != nil {
					return fmt.Errorf("fetching group lag: %w", err)
				}

				// Kafka reports a group that does not exist as state "Dead".
				l, ok := lags[groupName]
				if !ok || l.State == "Dead" {
					return fmt.Errorf("group %q not found", groupName)
				}

				if err := l.Error(); err != nil {
					return fmt.Errorf("describing group %q: %w", groupName, err)
				}

				if topic != "" {
					if _, ok := l.Lag[topic]; !ok {
						return fmt.Errorf("group %q has no committed offsets or assignments for topic %q", groupName, topic)
					}
				}

				detail.State = l.State
				detail.Members = len(l.Members)

				for _, p := range l.Lag.Sorted() {
					if topic != "" && p.Topic != topic {
						continue
					}

					row := partitionLag{
						Topic:           p.Topic,
						Partition:       p.Partition,
						CommittedOffset: p.Commit.At,
						EndOffset:       p.End.Offset,
						Lag:             p.Lag,
					}

					if p.Member != nil {
						row.Member = shared.MemberLabel(p.Member)
					}

					if p.Err != nil {
						row.Error = p.Err.Error()
					}

					if p.Lag > 0 {
						detail.TotalLag += p.Lag
					}

					detail.Partitions = append(detail.Partitions, row)
				}

				for i := range l.Members {
					m := &l.Members[i]

					assigned := shared.AssignedPartitions(m, topic)
					if topic != "" && len(assigned) == 0 {
						continue
					}

					detail.Assignments = append(detail.Assignments, memberAssignment{
						Member:   shared.MemberLabel(m),
						ClientID: m.ClientID,
						Host:     strings.TrimPrefix(m.ClientHost, "/"),
						Assigned: assigned,
					})
				}

				sort.Slice(detail.Assignments, func(i, j int) bool {
					return detail.Assignments[i].Member < detail.Assignments[j].Member
				})

				return nil
			})
			if err != nil {
				return err
			}

			if shared.OutputFormat(params) == "json" {
				return shared.PrintJSON(detail)
			}

			fmt.Printf("\nGroup:      %s\n", detail.Group)
			if detail.Topic != "" {
				fmt.Printf("Topic:      %s\n", detail.Topic)
			}
			fmt.Printf("State:      %s\n", detail.State)
			fmt.Printf("Members:    %d\n", detail.Members)
			fmt.Printf("Total lag:  %d\n\n", detail.TotalLag)

			fmt.Printf("  %-40s  %9s  %17s  %10s  %10s  %s\n",
				"TOPIC", "PARTITION", "COMMITTED-OFFSET", "END-OFFSET", "LAG", "MEMBER")
			fmt.Printf("  %-40s  %9s  %17s  %10s  %10s  %s\n",
				shared.Dashes(40), shared.Dashes(9), shared.Dashes(17), shared.Dashes(10), shared.Dashes(10), shared.Dashes(6))

			for _, p := range detail.Partitions {
				member := p.Member
				if p.Error != "" {
					member = "error: " + p.Error
				}

				fmt.Printf("  %-40s  %9d  %17s  %10s  %10s  %s\n",
					p.Topic, p.Partition, shared.FormatOffset(p.CommittedOffset),
					shared.FormatOffset(p.EndOffset), shared.FormatOffset(p.Lag), member)
			}

			if len(detail.Assignments) == 0 {
				fmt.Println("\nNo active members.")

				return nil
			}

			fmt.Printf("\n  %-50s  %s\n", "MEMBER", "ASSIGNED PARTITIONS")
			fmt.Printf("  %-50s  %s\n", shared.Dashes(50), shared.Dashes(19))

			for _, a := range detail.Assignments {
				fmt.Printf("  %-50s  %s\n", a.Member, formatAssigned(a.Assigned))
			}

			return nil
		},
	}
}

// formatAssigned renders a member's assignment as "topic-a: 0,1,2; topic-b: 3",
// with topics sorted.
func formatAssigned(assigned map[string][]int32) string {
	if len(assigned) == 0 {
		return "-"
	}

	topics := make([]string, 0, len(assigned))
	for t := range assigned {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	parts := make([]string, 0, len(topics))
	for _, t := range topics {
		ps := make([]string, 0, len(assigned[t]))
		for _, p := range assigned[t] {
			ps = append(ps, fmt.Sprint(p))
		}

		parts = append(parts, t+": "+strings.Join(ps, ","))
	}

	return strings.Join(parts, "; ")
}
