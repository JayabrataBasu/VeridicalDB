package storage

import (
	"crypto/sha256"
	"fmt"
	"strings"
)

// FileName returns a name for a file that belongs to something named by a user.
// Most names stay as they are. Characters that are not allowed in the file names
// of some system, or that separate directories, are escaped.
func FileName(name string) string {
	var b strings.Builder
	for _, c := range []byte(name) {
		if c < 0x20 || strings.IndexByte(`%/\\:*?"<>|`, c) >= 0 {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	if b.Len() > 200 { // file systems allow 255 bytes
		return fmt.Sprintf("%s%%%x", b.String()[:120], sha256.Sum256([]byte(name)))
	}
	return b.String()
}
