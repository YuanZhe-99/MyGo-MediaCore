//go:build !windows && !unix

package optimizer

import "errors"

// FreeDiskBytes is unsupported on this platform and returns an error.
func FreeDiskBytes(string) (uint64, error) {
	return 0, errors.New("optimizer: free disk query unsupported on this platform")
}
