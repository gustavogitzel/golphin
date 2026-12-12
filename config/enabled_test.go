package config

import "testing"

func boolPtr(b bool) *bool { return &b }

func TestPublisherConfigIsEnabled(t *testing.T) {
	tests := []struct {
		name    string
		enabled *bool
		want    bool
	}{
		{name: "nil defaults to enabled", enabled: nil, want: true},
		{name: "false disables", enabled: boolPtr(false), want: false},
		{name: "true enables", enabled: boolPtr(true), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := PublisherConfig{Enabled: tt.enabled}
			if got := cfg.IsEnabled(); got != tt.want {
				t.Fatalf("PublisherConfig.IsEnabled() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSubscriberConfigIsEnabled(t *testing.T) {
	tests := []struct {
		name    string
		enabled *bool
		want    bool
	}{
		{name: "nil defaults to enabled", enabled: nil, want: true},
		{name: "false disables", enabled: boolPtr(false), want: false},
		{name: "true enables", enabled: boolPtr(true), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := SubscriberConfig{Enabled: tt.enabled}
			if got := cfg.IsEnabled(); got != tt.want {
				t.Fatalf("SubscriberConfig.IsEnabled() = %v, want %v", got, tt.want)
			}
		})
	}
}
