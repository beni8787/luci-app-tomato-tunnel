package tunnel

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"time"
)

func (p *Pool) Iface() string { return p.dialer.Iface }

func DirectDialer(iface string) *net.Dialer { return (&Dialer{Iface: iface}).netDialer() }

func ListenUDPOn(iface string) (*net.UDPConn, error) {
	lc := net.ListenConfig{}
	if iface != "" {
		lc.Control = func(network, address string, c syscall.RawConn) error {
			var serr error
			if err := c.Control(func(fd uintptr) { serr = bindToDevice(int(fd), iface) }); err != nil {
				return err
			}
			return serr
		}
	}
	pc, err := lc.ListenPacket(context.Background(), "udp", ":0")
	if err != nil {
		return nil, err
	}
	return pc.(*net.UDPConn), nil
}

func (p *Pool) IsDirect() bool { return p.P.Type == "direct" }

func (p *Pool) connectDirect(ctx context.Context) error {
	iface := p.dialer.Iface
	if iface != "" {
		ifi, err := net.InterfaceByName(iface)
		if err != nil {
			return fmt.Errorf("interface %s not found: %w", iface, err)
		}
		if ifi.Flags&net.FlagUp == 0 {
			return fmt.Errorf("interface %s is down", iface)
		}
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrNoSession
	}
	p.dr = true
	p.mu.Unlock()
	via := iface
	if via == "" {
		via = "auto"
	}
	p.Log.Infof("connect", "Profile %s: %s", p.P.Name, p.P.Label())
	p.Log.Okf("direct", "Direct mode ready via %s (no VPN)", via)
	return nil
}

func (p *Pool) dialDirect(addr string) (net.Conn, error) {
	p.mu.Lock()
	ok := p.dr && !p.closed
	p.mu.Unlock()
	if !ok {
		return nil, ErrNoSession
	}
	ctx, cancel := context.WithTimeout(p.ctx, 20*time.Second)
	defer cancel()
	c, err := p.dialer.netDialer().DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	p.streams.Add(1)
	return &countConn{Conn: c, p: p}, nil
}
