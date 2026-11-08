package config

import (
	"errors"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
	"github.com/tharunn0/castor/internal/telemetry"
)

var ErrAdminTokenRequired = errors.New("ADMIN_TOKEN is required in prod and staging")

// Config holds runtime configuration for the metadata-svc node.
type Config struct {
	NodeID   string
	GRPCAddr string
	RaftAddr string
	// RaftAdvertiseAddr is advertised to peers verbatim (e.g. a stable DNS
	// name); empty means advertise the resolved RaftAddr.
	RaftAdvertiseAddr string
	MetricsAddr       string
	DataDir           string
	RaftBootstrap     bool
	Peers             map[string]string // map[nodeID]raftAddr
	// AdminToken guards /admin/*; empty leaves the endpoints open (dev only).
	AdminToken string
	Env        string

	RaftLogOutput io.Writer
}

// Load loads metadata-svc configuration from environment variables.
func Load() Config {
	_ = godotenv.Load()

	nodeID := getEnv("NODE_ID", "metadata-1")
	grpcAddr := getEnv("GRPC_ADDR", ":9090")
	raftAddr := getEnv("RAFT_ADDR", "127.0.0.1:9091")
	metricsAddr := getEnv("METRICS_ADDR", ":9096")
	dataDir := getEnv("DATA_DIR", "data/metadata")
	bootstrapStr := getEnv("RAFT_BOOTSTRAP", "true")
	raftLogOutputValue := getEnv("RAFT_LOG_OUTPUT", "stderr") // stderr, discard
	raftAdvAddr := os.Getenv("RAFT_ADVERTISE_ADDR")

	bootstrap, err := strconv.ParseBool(bootstrapStr)
	if err != nil {
		bootstrap = true
	}

	peersRaw := getEnv("RAFT_PEERS", "")
	peers := make(map[string]string)
	if peersRaw != "" {
		for entry := range strings.SplitSeq(peersRaw, ",") {
			parts := strings.Split(strings.TrimSpace(entry), "=")
			if len(parts) == 2 {
				peers[parts[0]] = parts[1]
			}
		}
	}

	var raftLogOutput io.Writer
	switch raftLogOutputValue {
	case "stderr":
		raftLogOutput = os.Stderr
	case "discard":
		raftLogOutput = io.Discard
	default:
		raftLogOutput = io.Discard
	}

	return Config{
		NodeID:            nodeID,
		GRPCAddr:          grpcAddr,
		RaftAddr:          raftAddr,
		RaftAdvertiseAddr: raftAdvAddr,
		MetricsAddr:       metricsAddr,
		DataDir:           dataDir,
		RaftBootstrap:     bootstrap,
		Peers:             peers,
		RaftLogOutput:     raftLogOutput,
		AdminToken:        os.Getenv("ADMIN_TOKEN"),
		Env:               telemetry.GetEnv(),
	}
}

func (c Config) Validate() error {
	if c.Env != telemetry.EnvProd && c.Env != telemetry.EnvStage {
		return nil
	}
	if c.AdminToken == "" {
		return ErrAdminTokenRequired
	}
	return nil
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
