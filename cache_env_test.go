package flowhawk

import "os"

// Tests never keep a config in the real temp folder: one run's file would be read by the next (the cache test names
// its own path).
func init() { os.Setenv("FLOWHAWK_CONFIG_CACHE", "off") }
