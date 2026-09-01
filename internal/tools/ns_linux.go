//go:build linux

package tools

import (
	"os/exec"
	"syscall"
)

// applyNamespaces sets network namespace isolation when allowNet is false.
// Best effort: if the kernel disallows it, return the error so the caller can fail fast.
func applyNamespaces(cmd *exec.Cmd, allowNet bool) error {
	if allowNet {
		return nil
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUSER | syscall.CLONE_NEWPID | syscall.CLONE_NEWNET | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: syscall.Getuid(), Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: syscall.Getgid(), Size: 1},
		},
		// Drop setgroups to avoid EPERM when using user namespaces
		GidMappingsEnableSetgroups: false,
	}
	// Make mount namespace private
	cmd.SysProcAttr.Unshareflags = syscall.CLONE_NEWNS
	return nil
}
