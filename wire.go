package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/vmihailenco/msgpack/v5"
	"io"
	"log"
	"net"
	"slices"
	"sync"
	"time"
)

// SMON | version | type | reserved | uint64 sequence | uint32 payload size
func sendFrame(w io.Writer, p Packet) error {
	var h [20]byte
	copy(h[:], "SMON")
	h[4] = 1
	h[5] = p.Kind
	binary.BigEndian.PutUint64(h[8:], p.ID)
	var payload any
	switch p.Kind {
	case register:
		payload = p.Node
	case snapshot, final:
		payload = p.Day
	case alert, recovery:
		payload = p.Event
	case ping, ack, rejected:
	default:
		return errors.New("unknown type")
	}
	var data []byte
	if payload != nil {
		var e error
		data, e = msgpack.Marshal(payload)
		if e != nil {
			return e
		}
	}
	if len(data) > 65536 {
		return errors.New("frame too large")
	}
	binary.BigEndian.PutUint32(h[16:], uint32(len(data)))
	_, e := w.Write(append(h[:], data...))
	return e
}
func readFrame(r io.Reader) (Packet, error) {
	var h [20]byte
	var p Packet
	if _, e := io.ReadFull(r, h[:]); e != nil {
		return p, e
	}
	n := binary.BigEndian.Uint32(h[16:])
	if string(h[:4]) != "SMON" || h[4] != 1 || h[6] != 0 || h[7] != 0 || n > 65536 {
		return p, errors.New("invalid header")
	}
	p.ID = binary.BigEndian.Uint64(h[8:])
	p.Kind = h[5]
	var dest any
	switch p.Kind {
	case register:
		dest = &p.Node
	case snapshot, final:
		dest = &p.Day
	case alert, recovery:
		dest = &p.Event
	case ack, ping, rejected:
		if n != 0 {
			return p, errors.New("unexpected data")
		}
		return p, nil
	default:
		return p, errors.New("unknown type")
	}
	data := make([]byte, n)
	if _, e := io.ReadFull(r, data); e != nil {
		return p, e
	}
	e := msgpack.Unmarshal(data, dest)
	return p, e
}
func exchange(conn net.Conn, p Packet) error {
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	if e := sendFrame(conn, p); e != nil {
		return e
	}
	reply, e := readFrame(conn)
	if e != nil {
		return e
	}
	if reply.Kind == rejected && reply.ID == p.ID && p.Kind != register && p.Kind != ping {
		return errRejected
	}
	if reply.Kind != ack || reply.ID != p.ID {
		return errors.New("invalid ACK")
	}
	return nil
}
func (s *Store) serve(ctx context.Context, conn *tls.Conn) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	if e := conn.HandshakeContext(ctx); e != nil {
		return e
	}
	first, e := readFrame(conn)
	if e != nil {
		return e
	}
	if first.Kind != register {
		return errors.New("register first")
	}
	n := first.Node
	if e = s.register(n, time.Now(), first.ID); e != nil {
		return e
	}
	if e = sendFrame(conn, Packet{Kind: ack, ID: first.ID}); e != nil {
		return e
	}
	for {
		conn.SetReadDeadline(time.Now().Add(s.c.Notify.Timeout))
		p, e := readFrame(conn)
		if e != nil {
			return e
		}
		if p.Kind == register || p.Kind == ack || p.Kind == rejected {
			return errors.New("unexpected client frame")
		}
		result := ack
		if e = s.accept(n, p, time.Now()); errors.Is(e, errRejected) {
			result = rejected
		} else if e != nil {
			return e
		}
		conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if e = sendFrame(conn, Packet{Kind: result, ID: p.ID}); e != nil {
			return e
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
func (s *Store) listen(ctx context.Context, l net.Listener, cfg *tls.Config) error {
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	slots := make(chan struct{}, 128)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		conn, e := l.Accept()
		if e != nil {
			return e
		}
		select {
		case slots <- struct{}{}:
			wg.Go(func() {
				defer func() { <-slots }()
				if e := s.serve(ctx, tls.Server(conn, cfg)); e != nil && ctx.Err() == nil && !errors.Is(e, io.EOF) {
					log.Printf("connection %s: %v", conn.RemoteAddr(), e)
				}
			})
		default:
			conn.Close()
		}
	}
}
func (s *Store) session(ctx context.Context, cfg *tls.Config, ready func()) error {
	dial := tls.Dialer{Config: cfg, NetDialer: &net.Dialer{Timeout: 10 * time.Second}}
	dst := net.JoinHostPort(s.c.Host, fmt.Sprint(s.c.Network.Port))
	conn, e := dial.DialContext(ctx, "tcp", dst)
	if e != nil {
		return e
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	var seq uint64
	if e = s.view(func(b *bucket) error { seq = b.Sequence(); return nil }); e != nil {
		return e
	}
	if e = exchange(conn, Packet{Kind: register, Node: s.Me, ID: seq}); e != nil {
		return e
	}
	ready()
	log.Printf("registered with %s", conn.RemoteAddr())
	beat := time.NewTicker(s.c.Network.Heartbeat)
	defer beat.Stop()
	dns := time.NewTicker(s.c.Network.DNS)
	defer dns.Stop()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if e = s.drain(func(p Packet) error { return exchange(conn, p) }); e != nil {
			return e
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-beat.C:
			if e = exchange(conn, Packet{Kind: ping}); e != nil {
				return e
			}
		case <-dns.C:
			lookup, cancel := context.WithTimeout(ctx, 3*time.Second)
			ips, err := net.DefaultResolver.LookupHost(lookup, s.c.Host)
			cancel()
			if err == nil && len(ips) > 0 && !slices.Contains(ips, conn.RemoteAddr().(*net.TCPAddr).IP.String()) {
				return errors.New("collector DNS changed")
			}
		case <-tick.C:
		}
	}
}
func (s *Store) connect(ctx context.Context, cfg *tls.Config) {
	wait := s.c.Network.Min
	for ctx.Err() == nil {
		e := s.session(ctx, cfg, func() { wait = s.c.Network.Min })
		if ctx.Err() != nil {
			return
		}
		log.Printf("collector: %v, retry in %v", e, wait)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, s.c.Network.Max)
	}
}
