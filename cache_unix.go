//go:build unix

package flowhawk

import (
	"os"
	"syscall"
)

// ownedByMe: the file belongs to this process's user (the temp folder is shared).
func ownedByMe(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid()
}
