package golphin

import "testing"

func TestAggregateKeyString(t *testing.T) {
	k := AggregateKey{AggregateType: "order", AggregateID: "123"}
	if got, want := k.String(), "order:123"; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}

func TestParseAggregateKey(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    AggregateKey
		wantErr bool
	}{
		{"valid", "order:123", AggregateKey{AggregateType: "order", AggregateID: "123"}, false},
		{"no separator", "order", AggregateKey{}, true},
		{"id contains separator", "a:b:c", AggregateKey{AggregateType: "a", AggregateID: "b:c"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseAggregateKey(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("ParseAggregateKey(%q) expected error, got nil", tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseAggregateKey(%q) unexpected error: %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("ParseAggregateKey(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}
