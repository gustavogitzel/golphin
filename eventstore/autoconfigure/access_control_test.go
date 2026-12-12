package autoconfigure

import (
	"testing"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/eventstore"
)

func TestEventStoreAccessControlEmptyConfigFallsBackToPermissive(t *testing.T) {
	access, err := eventStoreAccessControl(config.AccessControlConfig{})
	if err != nil {
		t.Fatalf("eventStoreAccessControl() error = %v", err)
	}

	if access.Read.Policy != eventstore.EventStoreReadAccessPolicyAlways {
		t.Errorf("read policy = %v, want ALWAYS", access.Read.Policy)
	}
	if access.Read.AllowFailure {
		t.Error("read allow-failure = true, want false")
	}
	if access.Read.Rewrite.Policy != eventstore.EventStoreRewriteAccessPolicyNever {
		t.Errorf("rewrite policy = %v, want NEVER", access.Read.Rewrite.Policy)
	}
	if access.Write.Policy != eventstore.EventStoreWriteAccessPolicyAlways {
		t.Errorf("write policy = %v, want ALWAYS", access.Write.Policy)
	}
	if access.Write.AllowFailure {
		t.Error("write allow-failure = true, want false")
	}
	if access.Write.Constraints.MaxEventStreamSize != 1<<63-1 {
		t.Errorf("write constraints max-event-stream-size = %d, want unbounded", access.Write.Constraints.MaxEventStreamSize)
	}
}

func TestEventStoreAccessControlMapsAllWhenValues(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.AccessControlConfig
		want func(t *testing.T, access eventstore.EventStoreAccessControl)
	}{
		{
			name: "read never",
			cfg: config.AccessControlConfig{
				Read: config.ReadAccessControlConfig{When: "never", AllowFailure: true},
			},
			want: func(t *testing.T, access eventstore.EventStoreAccessControl) {
				if access.Read.Policy != eventstore.EventStoreReadAccessPolicyNever {
					t.Errorf("read policy = %v, want NEVER", access.Read.Policy)
				}
				if !access.Read.AllowFailure {
					t.Error("read allow-failure = false, want true")
				}
			},
		},
		{
			name: "read missing-or-fail",
			cfg: config.AccessControlConfig{
				Read: config.ReadAccessControlConfig{When: "missing-or-fail"},
			},
			want: func(t *testing.T, access eventstore.EventStoreAccessControl) {
				if access.Read.Policy != eventstore.EventStoreReadAccessPolicyMissingOrFail {
					t.Errorf("read policy = %v, want MISSING_OR_FAIL", access.Read.Policy)
				}
			},
		},
		{
			name: "rewrite missing",
			cfg: config.AccessControlConfig{
				Read: config.ReadAccessControlConfig{
					Rewrite: config.RewriteAccessControlConfig{When: "missing", AllowFailure: true},
				},
			},
			want: func(t *testing.T, access eventstore.EventStoreAccessControl) {
				if access.Read.Rewrite.Policy != eventstore.EventStoreRewriteAccessPolicyMissing {
					t.Errorf("rewrite policy = %v, want MISSING", access.Read.Rewrite.Policy)
				}
				if !access.Read.Rewrite.AllowFailure {
					t.Error("rewrite allow-failure = false, want true")
				}
			},
		},
		{
			name: "write fail",
			cfg: config.AccessControlConfig{
				Write: config.WriteAccessControlConfig{When: "fail", AllowFailure: true},
			},
			want: func(t *testing.T, access eventstore.EventStoreAccessControl) {
				if access.Write.Policy != eventstore.EventStoreWriteAccessPolicyFail {
					t.Errorf("write policy = %v, want FAIL", access.Write.Policy)
				}
				if !access.Write.AllowFailure {
					t.Error("write allow-failure = false, want true")
				}
			},
		},
		{
			name: "write never",
			cfg: config.AccessControlConfig{
				Write: config.WriteAccessControlConfig{When: "never"},
			},
			want: func(t *testing.T, access eventstore.EventStoreAccessControl) {
				if access.Write.Policy != eventstore.EventStoreWriteAccessPolicyNever {
					t.Errorf("write policy = %v, want NEVER", access.Write.Policy)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			access, err := eventStoreAccessControl(tt.cfg)
			if err != nil {
				t.Fatalf("eventStoreAccessControl() error = %v", err)
			}
			tt.want(t, access)
		})
	}
}

func TestEventStoreAccessControlMapsWriteConstraints(t *testing.T) {
	cfg := config.AccessControlConfig{
		Write: config.WriteAccessControlConfig{
			When: "always",
			Constraints: &config.WriteConstraintsConfig{
				MaxEventStreamSize:               1000,
				MaxEventStreamVersionSize:        500,
				MaxEventStreamVersionSizeInBytes: 1048576,
			},
		},
	}

	access, err := eventStoreAccessControl(cfg)
	if err != nil {
		t.Fatalf("eventStoreAccessControl() error = %v", err)
	}

	c := access.Write.Constraints
	if c.MaxEventStreamSize != 1000 || c.MaxEventStreamVersionSize != 500 || c.MaxEventStreamVersionSizeInBytes != 1048576 {
		t.Errorf("write constraints = %+v, want 1000/500/1048576", c)
	}
}

func TestEventStoreAccessControlRejectsZeroConstraint(t *testing.T) {
	cfg := config.AccessControlConfig{
		Write: config.WriteAccessControlConfig{
			Constraints: &config.WriteConstraintsConfig{
				MaxEventStreamSize:               1000,
				MaxEventStreamVersionSize:        500,
				MaxEventStreamVersionSizeInBytes: 0,
			},
		},
	}

	if _, err := eventStoreAccessControl(cfg); err == nil {
		t.Fatal("eventStoreAccessControl() accepted zero constraint, want error")
	}
}

func TestEventStoreAccessControlRejectsUnknownWhen(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.AccessControlConfig
	}{
		{
			name: "read",
			cfg:  config.AccessControlConfig{Read: config.ReadAccessControlConfig{When: "bogus"}},
		},
		{
			name: "rewrite",
			cfg:  config.AccessControlConfig{Read: config.ReadAccessControlConfig{Rewrite: config.RewriteAccessControlConfig{When: "bogus"}}},
		},
		{
			name: "write",
			cfg:  config.AccessControlConfig{Write: config.WriteAccessControlConfig{When: "bogus"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := eventStoreAccessControl(tt.cfg); err == nil {
				t.Fatal("eventStoreAccessControl() accepted unknown when, want error")
			}
		})
	}
}
