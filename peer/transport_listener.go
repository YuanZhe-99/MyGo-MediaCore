package peer

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"
)

// ListenerTCP returns the current service port and whether its socket accepts 127.0.0.1.
// Both values describe the same listener generation. Unknown socket types fail closed.
func (s *Server) ListenerTCP() (uint16, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.muxLn == nil {
		return 0, false
	}
	ln := s.muxLn.base
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || addr.Port <= 0 || addr.Port > 65535 {
		return 0, false
	}
	port := uint16(addr.Port)
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		return port, false
	}
	if ip := addr.IP.To4(); ip != nil {
		return port, ip.IsUnspecified() || ip.Equal(net.IPv4(127, 0, 0, 1))
	}
	if !addr.IP.Equal(net.IPv6unspecified) {
		return port, false
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return port, false
	}
	var dual bool
	err = raw.Control(func(fd uintptr) { dual = acceptsMappedIPv4(fd, syscall.GetsockoptInt) })
	return port, err == nil && dual
}

// acceptsMappedIPv4 reads IPV6_V6ONLY using the platform's descriptor or Windows handle type.
func acceptsMappedIPv4[T ~int | ~uintptr](fd uintptr, get func(T, int, int) (int, error)) bool {
	only, err := get(T(fd), syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY)
	return err == nil && only == 0
}

// muxListener multiplexes a TCP listener with injected inbound streams (such as
// EasyTier MyGo userspace bridge.ListenInbound connections) so both pass
// through the same TLS 1.3 mTLS listener while preserving real peer RemoteAddr.
type muxListener struct {
	base       net.Listener
	conns      chan net.Conn
	errs       chan error
	done       chan struct{}
	acceptDone chan struct{}
	once       sync.Once
	injectMu   sync.Mutex
}

func newMuxListener(base net.Listener) *muxListener {
	ml := &muxListener{
		base:       base,
		conns:      make(chan net.Conn, 32),
		errs:       make(chan error, 1),
		done:       make(chan struct{}),
		acceptDone: make(chan struct{}),
	}
	go func() {
		defer close(ml.acceptDone)
		for {
			c, err := base.Accept()
			if err != nil {
				select {
				case <-ml.done:
					return
				default:
				}
				select {
				case ml.errs <- err:
				default:
				}
				return
			}
			select {
			case <-ml.done:
				_ = c.Close()
				return
			default:
			}
			select {
			case ml.conns <- c:
			case <-ml.done:
				_ = c.Close()
				return
			}
		}
	}()
	return ml
}

func (ml *muxListener) Accept() (net.Conn, error) {
	select {
	case c := <-ml.conns:
		select {
		case <-ml.done:
			_ = c.Close()
			return nil, net.ErrClosed
		default:
		}
		return c, nil
	case err := <-ml.errs:
		// The base accept pump has exited. Never let HTTP retry forever.
		return nil, fmt.Errorf("peer: listener stopped: %w", err)
	case <-ml.done:
		return nil, net.ErrClosed
	}
}

func (ml *muxListener) Close() error {
	var err error
	ml.once.Do(func() {
		ml.injectMu.Lock()
		close(ml.done)
		ml.injectMu.Unlock()
		err = ml.base.Close()
		<-ml.acceptDone
		for {
			select {
			case c := <-ml.conns:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return err
}

func (ml *muxListener) Addr() net.Addr {
	return ml.base.Addr()
}

func (ml *muxListener) Inject(c net.Conn) error {
	if c == nil {
		return errors.New("peer: nil injected conn")
	}
	ml.injectMu.Lock()
	select {
	case <-ml.done:
		ml.injectMu.Unlock()
		_ = c.Close()
		return net.ErrClosed
	default:
	}
	select {
	case ml.conns <- c:
		ml.injectMu.Unlock()
		return nil
	default:
		ml.injectMu.Unlock()
		_ = c.Close()
		return errors.New("peer: inbound queue full")
	}
}
