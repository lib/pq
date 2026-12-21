//go:build linux

package pq

import (
	"context"
	"database/sql"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq/internal/pqtest"
	"github.com/lib/pq/internal/pqutil"
	"github.com/lib/pq/internal/proto"
)

// Actually testing the keepalives and tcp_user_timeout behaviour is not
// straight-forward, so just test that the socket options are set correctly.
//
// Test only on Linux so we don't need to abstract a bunch of things just for
// tests: it's okay to rely on SetKeepAliveConfig() to test/handle it works on
// all (supported) platforms.
func TestSocketOptions(t *testing.T) {
	f := pqtest.NewFake(t, func(f pqtest.Fake, cn net.Conn) {
		f.Startup(cn, nil)
		for {
			code, _, ok := f.ReadMsg(cn)
			if !ok {
				return
			}
			switch code {
			case proto.Query:
				f.WriteMsg(cn, proto.EmptyQueryResponse, "")
				f.WriteMsg(cn, proto.ReadyForQuery, "I")
			case proto.Terminate:
				cn.Close()
				return
			}
		}
	})

	get := func(t *testing.T, db *sql.DB) (net.KeepAliveConfig, time.Duration) {
		cn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var (
			ka  net.KeepAliveConfig
			uto time.Duration
		)
		err = cn.Raw(func(c any) error {
			sc, err := c.(*conn).c.(*net.TCPConn).SyscallConn()
			if err != nil {
				return err
			}
			return sc.Control(func(fd uintptr) {
				keep, _ := syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_KEEPALIVE)
				idle, _ := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE)
				intvl, _ := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL)
				cnt, _ := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT)
				t, _ := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, pqutil.TCP_USER_TIMEOUT)
				uto = time.Duration(t) * time.Millisecond
				ka = net.KeepAliveConfig{
					Enable:   keep != 0,
					Idle:     time.Duration(idle) * time.Second,
					Interval: time.Duration(intvl) * time.Second,
					Count:    cnt,
				}
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		return ka, uto
	}

	tests := []struct {
		dsn         string
		wantTimeout time.Duration
		want        net.KeepAliveConfig
	}{
		{"",
			0, net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 15 * time.Second, Count: 9}},
		{"keepalives=1 keepalives_idle=0 keepalives_interval=0 keepalives_count=0",
			0, net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 15 * time.Second, Count: 9}},
		{"keepalives=1 keepalives_idle=50 keepalives_interval=60 keepalives_count=70",
			0, net.KeepAliveConfig{Enable: true, Idle: 50 * time.Second, Interval: 60 * time.Second, Count: 70}},
		{"keepalives=0 keepalives_idle=50 keepalives_interval=60 keepalives_count=70",
			0, net.KeepAliveConfig{Enable: false, Idle: 50 * time.Second, Interval: 60 * time.Second, Count: 70}},

		{"tcp_user_timeout=1",
			time.Millisecond, net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 15 * time.Second, Count: 9}},
		{"tcp_user_timeout=80 keepalives=1 keepalives_idle=50 keepalives_interval=60 keepalives_count=70",
			80 * time.Millisecond, net.KeepAliveConfig{Enable: true, Idle: 50 * time.Second, Interval: 60 * time.Second, Count: 70}},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			db := pqtest.MustDB(t, f.DSN()+" "+tt.dsn)
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}

			have, haveTimeout := get(t, db)
			if have != tt.want {
				t.Errorf("\nhave: %#v\nwant: %#v", have, tt.want)
			}
			if haveTimeout != tt.wantTimeout {
				t.Errorf("\nhave: %v\nwant: %v", haveTimeout, tt.wantTimeout)
			}
		})
	}
}
