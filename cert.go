package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

func exclusive(path string, data []byte) error {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	if _, e = f.Write(data); e != nil {
		f.Close()
		return e
	}
	return f.Close()
}
func keyPEM(k ed25519.PrivateKey) []byte {
	b, e := x509.MarshalPKCS8PrivateKey(k)
	if e != nil {
		panic(e)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: b})
}
func certPEM(b []byte) []byte { return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: b}) }
func generate(dir, domain string, renew bool) error {
	if domain == "" {
		return errors.New("specify --domain monitor.example.com")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	path := func(name string) string { return filepath.Join(dir, name) }
	now := time.Now()
	ca := &x509.Certificate{Subject: pkix.Name{CommonName: "ServerMonitor CA"}, IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(20, 0, 0)}
	var key ed25519.PrivateKey
	var raw []byte
	if renew {
		pair, e := tls.LoadX509KeyPair(path("ca.crt"), path("ca.key"))
		if e != nil {
			return e
		}
		var ok bool
		key, ok = pair.PrivateKey.(ed25519.PrivateKey)
		if !ok {
			return errors.New("expected Ed25519 CA")
		}
		raw = pair.Certificate[0]
		dir = path("renewed")
		if e = os.Mkdir(dir, 0700); e != nil {
			return e
		}
	} else {
		pub, k, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			return e
		}
		key = k
		raw, e = x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
		if e != nil {
			return e
		}
		if e = exclusive(path("ca.key"), keyPEM(key)); e != nil {
			return e
		}
		if e = exclusive(path("ca.crt"), certPEM(raw)); e != nil {
			return e
		}
	}
	ca, e := x509.ParseCertificate(raw)
	if e != nil {
		return e
	}
	if !ca.IsCA || now.After(ca.NotAfter) {
		return errors.New("invalid CA")
	}
	for _, role := range []string{"server", "agent"} {
		pub, k, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			return e
		}
		serial, e := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 126))
		if e != nil {
			return e
		}
		leaf := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: role}, NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(5, 0, 0), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		if leaf.NotAfter.After(ca.NotAfter) {
			leaf.NotAfter = ca.NotAfter
		}
		if role == "server" {
			leaf.ExtKeyUsage[0] = x509.ExtKeyUsageServerAuth
			if ip := net.ParseIP(domain); ip != nil {
				leaf.IPAddresses = []net.IP{ip}
			} else {
				leaf.DNSNames = []string{domain}
			}
		}
		der, e := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		if e != nil {
			return e
		}
		bundle := append(certPEM(der), keyPEM(k)...)
		bundle = append(bundle, certPEM(raw)...)
		if e = exclusive(path(role+".pem"), bundle); e != nil {
			return e
		}
	}
	return nil
}
func loadTLS(dir string, server bool, host string) (*tls.Config, error) {
	name, usage := "agent.pem", x509.ExtKeyUsageClientAuth
	if server {
		name, usage = "server.pem", x509.ExtKeyUsageServerAuth
	}
	f := filepath.Join(dir, name)
	pair, e := tls.LoadX509KeyPair(f, f)
	if e != nil {
		return nil, e
	}
	if len(pair.Certificate) != 2 {
		return nil, fmt.Errorf("%s must contain leaf, key and CA", name)
	}
	ca, e := x509.ParseCertificate(pair.Certificate[1])
	if e != nil || !ca.IsCA {
		return nil, errors.New("invalid root")
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	leaf, e := x509.ParseCertificate(pair.Certificate[0])
	if e != nil {
		return nil, e
	}
	if _, e = leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{usage}}); e != nil {
		return nil, e
	}
	pair.Certificate = pair.Certificate[:1]
	pair.Leaf = leaf
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}
	if server {
		cfg.ClientCAs = roots
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		cfg.RootCAs = roots
		cfg.ServerName = host
	}
	return cfg, nil
}
