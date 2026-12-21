//go:build !linux

package pqutil

import (
	"net"
	"time"
)

func SetTCPUserTimeout(*net.TCPConn, time.Duration) error { return nil }
