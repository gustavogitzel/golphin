package golphin

import "testing"

func TestNewVersion(t *testing.T) {
	tests := []struct {
		name    string
		in      int64
		want    Version
		wantErr bool
	}{
		{"zero", 0, MinVersion, false},
		{"start", 1, StartVersion, false},
		{"positive", 42, Version(42), false},
		{"negative", -1, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewVersion(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("NewVersion(%d) expected error, got nil", tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewVersion(%d) unexpected error: %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("NewVersion(%d) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}

func TestVersionIncDec(t *testing.T) {
	t.Run("inc", func(t *testing.T) {
		if got := MinVersion.Inc(); got != StartVersion {
			t.Fatalf("MinVersion.Inc() = %d, want %d", got, StartVersion)
		}
	})
	t.Run("dec positive", func(t *testing.T) {
		got, err := StartVersion.Dec()
		if err != nil {
			t.Fatalf("StartVersion.Dec() unexpected error: %v", err)
		}
		if got != MinVersion {
			t.Fatalf("StartVersion.Dec() = %d, want %d", got, MinVersion)
		}
	})
	t.Run("dec min", func(t *testing.T) {
		if _, err := MinVersion.Dec(); err == nil {
			t.Fatal("MinVersion.Dec() expected error, got nil")
		}
	})
}

func TestVersionRange(t *testing.T) {
	r := NewVersionRange(StartVersion, Version(3))
	if !r.Contains(StartVersion) || !r.Contains(Version(3)) {
		t.Fatal("boundary versions must be contained")
	}
	if r.Contains(MinVersion) || r.Contains(Version(4)) {
		t.Fatal("out-of-range versions must not be contained")
	}
	if r.IsEmpty() {
		t.Fatal("non-empty range reported empty")
	}

	empty := NewVersionRange(Version(3), StartVersion)
	if !empty.IsEmpty() {
		t.Fatal("start>end range must be empty")
	}
	if empty.Contains(Version(2)) {
		t.Fatal("empty range must not contain any version")
	}

	var got []Version
	for v := range r.All() {
		got = append(got, v)
	}
	want := []Version{Version(1), Version(2), Version(3)}
	if len(got) != len(want) {
		t.Fatalf("All() length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("All()[%d] = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestVersionAccessors(t *testing.T) {
	v := Version(42)
	if v.ToInt64() != 42 {
		t.Fatalf("ToInt64() = %d, want 42", v.ToInt64())
	}
	if v.String() != "42" {
		t.Fatalf("String() = %q, want %q", v.String(), "42")
	}
}

func TestVersionRangeAccessors(t *testing.T) {
	r := NewVersionRange(Version(1), Version(3))
	if r.Start() != Version(1) || r.End() != Version(3) {
		t.Fatal("Start/End must match the constructor args")
	}
}

func TestVersionRangeAllEarlyStop(t *testing.T) {
	r := NewVersionRange(Version(1), Version(100))
	count := 0
	for range r.All() {
		count++
		if count >= 3 {
			break
		}
	}
	if count != 3 {
		t.Fatalf("early stop count = %d, want 3", count)
	}
}
