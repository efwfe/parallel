//go:build !windows

package mihomo

import "os/exec"

func configureCmd(_ *exec.Cmd) {}
