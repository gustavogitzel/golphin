package redis

import "testing"

func TestConsistencyLevelIsAvailable(t *testing.T) {
	cases := []struct {
		name      string
		level     ConsistencyLevel
		available int
		total     int
		want      bool
	}{
		{"all equal", All, 3, 3, true},
		{"all not equal", All, 2, 3, false},
		{"quorum majority of 5", Quorum, 3, 5, true},
		{"quorum exact majority of 4", Quorum, 3, 4, true},
		{"quorum below majority", Quorum, 2, 5, false},
		{"unspecified", 0, 5, 5, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.level.IsAvailable(c.available, c.total); got != c.want {
				t.Fatalf("IsAvailable(%d, %d) = %v, want %v", c.available, c.total, got, c.want)
			}
		})
	}
}

func TestConsistencyLevelString(t *testing.T) {
	if got := All.String(); got != "ALL" {
		t.Fatalf("All.String() = %q", got)
	}
	if got := Quorum.String(); got != "QUORUM" {
		t.Fatalf("Quorum.String() = %q", got)
	}
	if got := ConsistencyLevel(0).String(); got != "ConsistencyLevel(0)" {
		t.Fatalf("unspecified String() = %q", got)
	}
}
