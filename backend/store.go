package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Connections remembered from a successful connect. The workbench RPC only
// carries the connection id, so without this a sidecar restart (or a restored
// DBX tab that never re-runs the connect lifecycle) leaves us with no broker
// address and every query fails with "missing broker address".
// Secrets are deliberately not stored.

type storedConn struct {
	Seeds       []string `json:"seeds"`
	ClientID    string   `json:"clientId"`
	Mechanism   string   `json:"mechanism"`
	Username    string   `json:"username"`
	TLS         bool     `json:"tls"`
	TLSVerify   bool     `json:"tlsVerify"`
	TimeoutSecs int      `json:"timeoutSecs"`
}

var storeMutex sync.Mutex

func storePath() string {
	dir := os.Getenv("DBX_PLUGIN_DATA_DIR")
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "connections.json")
}

func readStore() map[string]storedConn {
	items := map[string]storedConn{}
	path := storePath()
	if path == "" {
		return items
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return items
	}
	_ = json.Unmarshal(data, &items)
	return items
}

func loadStoredConn(id string) (connConfig, bool) {
	if id == "" {
		return connConfig{}, false
	}
	storeMutex.Lock()
	defer storeMutex.Unlock()

	item, ok := readStore()[id]
	if !ok || len(item.Seeds) == 0 {
		return connConfig{}, false
	}
	timeout := time.Duration(item.TimeoutSecs) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return connConfig{
		ID:        id,
		Seeds:     item.Seeds,
		ClientID:  item.ClientID,
		Mechanism: item.Mechanism,
		Username:  item.Username,
		TLS:       item.TLS,
		TLSVerify: item.TLSVerify,
		Timeout:   timeout,
	}, true
}

func saveStoredConn(cfg connConfig) {
	if len(cfg.Seeds) == 0 || cfg.ID == "" || strings.HasSuffix(cfg.ID, "#test") {
		return
	}
	path := storePath()
	if path == "" {
		return
	}

	storeMutex.Lock()
	defer storeMutex.Unlock()

	items := readStore()
	items[cfg.ID] = storedConn{
		Seeds:       cfg.Seeds,
		ClientID:    cfg.ClientID,
		Mechanism:   cfg.Mechanism,
		Username:    cfg.Username,
		TLS:         cfg.TLS,
		TLSVerify:   cfg.TLSVerify,
		TimeoutSecs: int(cfg.Timeout / time.Second),
	}
	data, err := json.MarshalIndent(items, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o600)
}
