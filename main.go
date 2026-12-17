package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	bolt "go.etcd.io/bbolt"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

var version = "dev"

const usage = `server-monitor [run|check|version|status|test-notify|cleanup]
server-monitor cert init --domain monitor.example.com
server-monitor cert renew --domain monitor.example.com
server-monitor cert info
server-monitor node retire UUID
server-monitor report YYYY-MM-DD [--queue]
server-monitor import-collector BACKUP.db --replace-collector-data
Run from the directory containing config.toml and the role PEM.
status, cleanup and report read the local database with the service stopped.`

func main() {
	if e := cli(os.Args[1:]); e != nil {
		log.Fatal(e)
	}
}
func cli(args []string) error {
	if len(args) == 0 {
		args = []string{"run"}
	}
	cmd := args[0]
	switch cmd {
	case "version", "--version":
		fmt.Println("server-monitor", version)
		return nil
	case "help", "--help", "-h":
		fmt.Println(usage)
		return nil
	case "cert":
		if len(args) < 2 {
			return errors.New(usage)
		}
		switch args[1] {
		case "init", "renew":
			fs := flag.NewFlagSet("cert", flag.ContinueOnError)
			domain := fs.String("domain", "", "collector DNS name")
			if e := fs.Parse(args[2:]); e != nil {
				return e
			}
			return generate(".", *domain, args[1] == "renew")
		case "info", "check":
			found := false
			for _, server := range []bool{true, false} {
				name := "agent.pem"
				if server {
					name = "server.pem"
				}
				if _, e := os.Stat(name); errors.Is(e, os.ErrNotExist) {
					continue
				}
				cfg, e := loadTLS(".", server, "")
				if e != nil {
					return e
				}
				leaf := cfg.Certificates[0].Leaf
				fmt.Printf("%s %v %v expires %s\n", name, leaf.DNSNames, leaf.IPAddresses, leaf.NotAfter.Format(time.RFC3339))
				found = true
			}
			if !found {
				return errors.New("missing agent.pem or server.pem")
			}
			return nil
		default:
			return errors.New(usage)
		}
	case "node", "import-collector", "run", "status", "cleanup", "report", "test-notify", "check":
	default:
		return errors.New(usage)
	}
	c, e := readConfig("config.toml")
	if e != nil {
		return e
	}
	if cmd == "test-notify" {
		if !c.Server {
			return errors.New("test-notify requires collector")
		}
		return sender(c).Send(context.Background(), "ServerMonitor · "+c.Node+" 飞书通知测试", rand.Text(), false)
	}
	if cmd == "node" || cmd == "import-collector" || cmd == "status" || cmd == "cleanup" || cmd == "report" {
		s, e := openStore(c)
		if e != nil {
			return e
		}
		defer s.db.Close()
		if cmd == "node" {
			if len(args) != 3 || args[1] != "retire" {
				return errors.New(usage)
			}
			return s.retire(args[2], time.Now())
		}
		if cmd == "import-collector" {
			if !c.Server || len(args) != 3 || args[2] != "--replace-collector-data" {
				return errors.New(usage)
			}
			return s.importCollector(args[1])
		}
		if cmd == "report" && len(args) == 3 && args[2] == "--queue" && c.Server {
			if _, e = time.Parse(time.DateOnly, args[1]); e != nil {
				return e
			}
			return s.enqueueReport(args[1], time.Now(), true)
		}
		if cmd == "cleanup" {
			return s.cleanup(time.Now())
		}
		return s.view(func(b *bucket) error {
			if cmd == "report" {
				if !c.Server || len(args) != 2 {
					return errors.New(usage)
				}
				if _, e := time.Parse(time.DateOnly, args[1]); e != nil {
					return e
				}
				msg, e := reportText(b, args[1])
				if e == nil {
					fmt.Println(msg)
				}
				return e
			}
			fmt.Printf("%s %s\n%s\n", s.Me.ID, s.Me.Name, b.Get([]byte("monitor")))
			bad, e := list[Packet](b, "rejected/", 100)
			if e != nil {
				return e
			}
			for _, p := range bad {
				fmt.Printf("quarantined seq=%d type=%d since=%s\n", p.ID, p.Kind, time.Unix(p.Created, 0).In(zone))
			}
			ms, e := list[Member](b, "node/", math.MaxInt)
			for _, m := range ms {
				if m.Retired != 0 {
					continue
				}
				fmt.Printf("%s %s last=%s offline=%v\n", m.Node.ID, m.Node.Name, time.Unix(m.Last, 0).In(zone), m.Down)
			}
			return e
		})
	}
	cfg, e := loadTLS(".", c.Server, c.Host)
	if e != nil {
		return e
	}
	if cmd == "check" {
		r, e := sample(c.Monitor.Interfaces)
		if e != nil {
			return e
		}
		fmt.Println("ok", c.Node, "interfaces", r.Links)
		return nil
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if c.Storage.Compact {
		if e = compact(c); e != nil {
			return e
		}
	}
	s, e := openStore(c)
	if e != nil {
		return e
	}
	defer s.db.Close()
	var l net.Listener
	if c.Server {
		l, e = net.Listen("tcp", fmt.Sprintf(":%d", c.Network.Port))
		if e != nil {
			return e
		}
		defer l.Close()
	}
	log.Printf("server-monitor %s node=%s collector=%v", version, c.Node, c.Server)
	return s.run(ctx, cfg, l, sender(c))
}

// Compact only on startup while holding the database lock. Rename on the same filesystem.
func compact(c Config) error {
	path := filepath.Join(c.Storage.Dir, "monitor.db")
	stat, e := os.Stat(path)
	if errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	if stat.Size() < 16<<20 {
		return nil
	}
	src, e := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if e != nil {
		return e
	}
	defer src.Close()
	if int64(src.Stats().FreePageN)*int64(src.Info().PageSize) < stat.Size()/2 {
		return nil
	}
	tmp, e := os.CreateTemp(c.Storage.Dir, ".compact-*")
	if e != nil {
		return e
	}
	tmp.Close()
	defer os.Remove(tmp.Name())
	dst, e := bolt.Open(tmp.Name(), 0600, nil)
	if e != nil {
		return e
	}
	e = bolt.Compact(dst, src, 4<<20)
	closed := dst.Close()
	if e != nil {
		return e
	}
	if closed != nil {
		return closed
	}
	return os.Rename(tmp.Name(), path)
}
