package shared

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
)

func TestMemberLabel(t *testing.T) {
	instance := "orders-0"

	tests := []struct {
		name string
		m    kadm.DescribedGroupMember
		want string
	}{
		{"client and host", kadm.DescribedGroupMember{ClientID: "orders-svc", ClientHost: "/10.0.0.5"}, "orders-svc@10.0.0.5"},
		{"static instance id", kadm.DescribedGroupMember{ClientID: "orders-svc", ClientHost: "/10.0.0.5", InstanceID: &instance}, "orders-0"},
	}

	for _, tt := range tests {
		if got := MemberLabel(&tt.m); got != tt.want {
			t.Errorf("%s: MemberLabel() = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestFormatOffset(t *testing.T) {
	for in, want := range map[int64]string{-1: "-", 0: "0", 42: "42"} {
		if got := FormatOffset(in); got != want {
			t.Errorf("FormatOffset(%d) = %q, want %q", in, got, want)
		}
	}
}
