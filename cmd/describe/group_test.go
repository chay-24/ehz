package describe

import "testing"

func TestFormatAssigned(t *testing.T) {
	tests := []struct {
		in   map[string][]int32
		want string
	}{
		{nil, "-"},
		{map[string][]int32{"orders": {0, 1, 2}}, "orders: 0,1,2"},
		{map[string][]int32{"payments": {3}, "orders": {0}}, "orders: 0; payments: 3"},
	}

	for _, tt := range tests {
		if got := formatAssigned(tt.in); got != tt.want {
			t.Errorf("formatAssigned(%v) = %q, want %q", tt.in, got, tt.want)
		}
	}
}
