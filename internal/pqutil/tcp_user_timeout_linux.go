//go:build linux

package pqutil

import (
	"net"
	"syscall"
	"time"
)

// TCP_USER_TIMEOUT syscall number; not in the syscall package for amd64, only
// other archs?
//
// Don't want to import x/sys for this as it's quite large; okay to just define
// here.
const TCP_USER_TIMEOUT = 0x12

func SetTCPUserTimeout(cn *net.TCPConn, d time.Duration) error {
	sc, err := cn.SyscallConn()
	if err != nil {
		return err
	}

	var err2 error
	err = sc.Control(func(fd uintptr) {
		err2 = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, TCP_USER_TIMEOUT, int(d.Milliseconds()))
	})
	if err != nil {
		return err
	}
	return err2
}
