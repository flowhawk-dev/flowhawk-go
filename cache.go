package flowhawk

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// The last config is kept in a file, so a short-lived process (a CronJob, a CLI) starts with it. Same file format
// and rules as the other SDKs.

// configCacheMaxAge: a saved config older than this is not used, so a process that hasn't reached the control plane
// for a week starts with the defaults.
const configCacheMaxAge = 7 * 24 * time.Hour

// configCachePath is the file a service's last config is kept in: one per control URL, service and key (hashed, so
// the key is not in the name), in the temp folder. FLOWHAWK_CONFIG_CACHE (env) names another path, or turns it off.
func configCachePath(url, service, apiKey, env string) string {
	switch env {
	case "off", "false", "0":
		return ""
	case "":
		return filepath.Join(os.TempDir(), "flowhawk-"+configCacheOwner(url, service, apiKey)+"-config.json")
	}
	return env
}

// configCacheOwner is who a saved config is for (control URL, service and key, hashed). It is kept in the file and
// checked on read, so a path shared by several services (FLOWHAWK_CONFIG_CACHE set in a base image) never hands one
// another's config.
func configCacheOwner(url, service, apiKey string) string {
	h := sha256.Sum256([]byte(url + "|" + service + "|" + apiKey))
	return hex.EncodeToString(h[:])[:16]
}

type cachedConfig struct {
	Hash    string          `json:"hash"`
	Config  json.RawMessage `json:"config"`
	SavedAt int64           `json:"savedAt"` // milliseconds since the epoch
	For     string          `json:"for,omitempty"`
}

// readCachedConfig returns the config saved by an earlier process, or nil. Only a file this user owns that nobody
// else can write is read, and an invalid, week-old or other service's one is ignored ("" owner: any).
func readCachedConfig(path string, now time.Time, owner string) (string, *RemoteConfig) {
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm()&0o022 != 0 || !ownedByMe(fi) {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", nil
	}
	var c cachedConfig
	if json.Unmarshal(b, &c) != nil || c.Hash == "" || len(c.Config) == 0 || now.Sub(time.UnixMilli(c.SavedAt)) > configCacheMaxAge || (owner != "" && c.For != owner) {
		return "", nil
	}
	cfg, err := ParseRemoteConfig(c.Config)
	if err != nil {
		return "", nil
	}
	return c.Hash, cfg
}

// writeCachedConfig saves a config for the next process: written beside the file and renamed over it, readable by
// this user only. A read-only or full disk only means the next process starts without it.
func writeCachedConfig(path, hash string, raw json.RawMessage, now time.Time, owner string) {
	b, err := json.Marshal(cachedConfig{Hash: hash, Config: raw, SavedAt: now.UnixMilli(), For: owner})
	if err != nil {
		return
	}
	tmp := fmt.Sprintf("%s.%d.tmp", path, os.Getpid())
	if os.WriteFile(tmp, b, 0o600) != nil {
		return
	}
	_ = os.Chmod(tmp, 0o600)
	if os.Rename(tmp, path) != nil {
		_ = os.Remove(tmp)
	}
}
