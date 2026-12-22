package shared

import (
	"sort"
	"strconv"
	"strings"

	"github.com/joewhite86/cli"
	"github.com/twmb/franz-go/pkg/kadm"
)

// TopicFilterFlag is the -t / --topic flag for group commands that narrows
// output to one topic.
var TopicFilterFlag = cli.Flag{
	Short:       "t",
	Name:        "topic",
	HasValue:    true,
	Description: "Only show consumption of this topic.",
}

// MemberLabel returns a short, human-readable name for a consumer group
// member: its static instance ID if it has one, otherwise client ID @ host.
func MemberLabel(m *kadm.DescribedGroupMember) string {
	if m.InstanceID != nil && *m.InstanceID != "" {
		return *m.InstanceID
	}

	return m.ClientID + "@" + strings.TrimPrefix(m.ClientHost, "/")
}

// AssignedPartitions returns the partitions assigned to m, keyed by topic and
// sorted. If topic is non-empty, only that topic is included. Members of
// non-consumer groups (such as Kafka Connect) have no partition assignment
// and return an empty map.
func AssignedPartitions(m *kadm.DescribedGroupMember, topic string) map[string][]int32 {
	out := map[string][]int32{}

	c, ok := m.Assigned.AsConsumer()
	if !ok {
		return out
	}

	for _, t := range c.Topics {
		if topic != "" && t.Topic != topic {
			continue
		}

		out[t.Topic] = append(out[t.Topic], t.Partitions...)
		ps := out[t.Topic]
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
	}

	return out
}

// FormatOffset renders an offset or lag for a table cell, showing "-" for the
// negative values Kafka uses to mean "none" or "unknown".
func FormatOffset(n int64) string {
	if n < 0 {
		return "-"
	}

	return strconv.FormatInt(n, 10)
}
