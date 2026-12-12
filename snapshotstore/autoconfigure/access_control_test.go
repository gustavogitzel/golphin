package autoconfigure

import (
	"testing"

	"github.com/gustavogitzel/golphin/config"
	"github.com/gustavogitzel/golphin/snapshotstore"
)

func TestSnapshotStoreAccessControlEmptyConfigFallsBackToPermissive(t *testing.T) {
	access, err := snapshotStoreAccessControl(config.AccessControlConfig{})
	if err != nil {
		t.Fatalf("snapshotStoreAccessControl() error = %v", err)
	}

	if access.Read.Policy != snapshotstore.SnapshotStoreReadAccessPolicyAlways {
		t.Errorf("read policy = %v, want ALWAYS", access.Read.Policy)
	}
	if access.Read.Rewrite.Policy != snapshotstore.SnapshotStoreRewriteAccessPolicyNever {
		t.Errorf("rewrite policy = %v, want NEVER", access.Read.Rewrite.Policy)
	}
	if access.Write.Policy != snapshotstore.SnapshotStoreWriteAccessPolicyAlways {
		t.Errorf("write policy = %v, want ALWAYS", access.Write.Policy)
	}
}

func TestSnapshotStoreAccessControlMapsAllWhenValues(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.AccessControlConfig
		want func(t *testing.T, access snapshotstore.SnapshotStoreAccessControl)
	}{
		{
			name: "read missing",
			cfg: config.AccessControlConfig{
				Read: config.ReadAccessControlConfig{When: "missing", AllowFailure: true},
			},
			want: func(t *testing.T, access snapshotstore.SnapshotStoreAccessControl) {
				if access.Read.Policy != snapshotstore.SnapshotStoreReadAccessPolicyMissing {
					t.Errorf("read policy = %v, want MISSING", access.Read.Policy)
				}
				if !access.Read.AllowFailure {
					t.Error("read allow-failure = false, want true")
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
			want: func(t *testing.T, access snapshotstore.SnapshotStoreAccessControl) {
				if access.Read.Rewrite.Policy != snapshotstore.SnapshotStoreRewriteAccessPolicyMissing {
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
			want: func(t *testing.T, access snapshotstore.SnapshotStoreAccessControl) {
				if access.Write.Policy != snapshotstore.SnapshotStoreWriteAccessPolicyFail {
					t.Errorf("write policy = %v, want FAIL", access.Write.Policy)
				}
				if !access.Write.AllowFailure {
					t.Error("write allow-failure = false, want true")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			access, err := snapshotStoreAccessControl(tt.cfg)
			if err != nil {
				t.Fatalf("snapshotStoreAccessControl() error = %v", err)
			}
			tt.want(t, access)
		})
	}
}

func TestSnapshotStoreAccessControlRejectsUnknownWhen(t *testing.T) {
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
			if _, err := snapshotStoreAccessControl(tt.cfg); err == nil {
				t.Fatal("snapshotStoreAccessControl() accepted unknown when, want error")
			}
		})
	}
}
