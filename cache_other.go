//go:build !unix

package flowhawk

import "os"

// ownedByMe: Windows gives each user their own temp folder.
func ownedByMe(os.FileInfo) bool { return true }
