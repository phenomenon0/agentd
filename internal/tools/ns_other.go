//go:build !linux

package tools

import (
	"errors"
	"os/exec"
)

func applyNamespaces(cmd *exec.Cmd, allowNet bool) error {
	if allowNet {
		return nil
	}
	return errors.New("namespaces unsupported on this platform")
}
