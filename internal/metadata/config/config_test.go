package config

import (
	"errors"
	"os"
	"testing"

	"github.com/tharunn0/castor/internal/telemetry"
)

func TestLoad_Defaults(t *testing.T) {
	os.Clearenv()

	cfg := Load()
	if cfg.NodeID != "metadata-1" {
		t.Errorf("expected default NodeID metadata-1, got %s", cfg.NodeID)
	}
	if cfg.MetricsAddr != ":9096" {
		t.Errorf("expected default MetricsAddr :9096, got %s", cfg.MetricsAddr)
	}
	if cfg.GRPCAddr != ":9090" {
		t.Errorf("expected default GRPCAddr :9090, got %s", cfg.GRPCAddr)
	}
}

func TestLoad_CustomMetricsAddr(t *testing.T) {
	t.Setenv("METRICS_ADDR", ":19096")
	t.Setenv("NODE_ID", "metadata-test")

	cfg := Load()
	if cfg.MetricsAddr != ":19096" {
		t.Errorf("expected custom MetricsAddr :19096, got %s", cfg.MetricsAddr)
	}
	if cfg.NodeID != "metadata-test" {
		t.Errorf("expected custom NodeID metadata-test, got %s", cfg.NodeID)
	}
}

func TestLoad_RaftAdvertiseAddr(t *testing.T) {
	t.Setenv("RAFT_ADDR", ":9091")
	t.Setenv("RAFT_ADVERTISE_ADDR", "metadata-0.metadata.castor.svc.cluster.local:9091")

	cfg := Load()
	if cfg.RaftAddr != ":9091" {
		t.Fatalf("RaftAddr = %q, want %q", cfg.RaftAddr, ":9091")
	}
	if cfg.RaftAdvertiseAddr != "metadata-0.metadata.castor.svc.cluster.local:9091" {
		t.Fatalf("RaftAdvertiseAddr = %q", cfg.RaftAdvertiseAddr)
	}
}

func TestLoad_RaftAdvertiseAddrDefaultsEmpty(t *testing.T) {
	t.Setenv("RAFT_ADVERTISE_ADDR", "")

	if cfg := Load(); cfg.RaftAdvertiseAddr != "" {
		t.Fatalf("RaftAdvertiseAddr = %q, want empty", cfg.RaftAdvertiseAddr)
	}
}

func TestLoad_AdminTokenAndEnv(t *testing.T) {
	t.Setenv("ADMIN_TOKEN", "admin-secret")
	t.Setenv("APP_ENV", "staging")

	cfg := Load()
	if cfg.AdminToken != "admin-secret" {
		t.Fatalf("AdminToken = %q", cfg.AdminToken)
	}
	if cfg.Env != telemetry.EnvStage {
		t.Fatalf("Env = %q, want %q", cfg.Env, telemetry.EnvStage)
	}
}

func TestValidate_AdminToken(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		token   string
		wantErr error
	}{
		{name: "dev without token", env: telemetry.EnvDev, token: "", wantErr: nil},
		{name: "test without token", env: telemetry.EnvTest, token: "", wantErr: nil},
		{name: "staging without token", env: telemetry.EnvStage, token: "", wantErr: ErrAdminTokenRequired},
		{name: "prod without token", env: telemetry.EnvProd, token: "", wantErr: ErrAdminTokenRequired},
		{name: "staging with token", env: telemetry.EnvStage, token: "s", wantErr: nil},
		{name: "prod with token", env: telemetry.EnvProd, token: "s", wantErr: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{Env: tt.env, AdminToken: tt.token}
			if err := cfg.Validate(); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
