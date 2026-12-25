// Package peer implements Media Core's authenticated, encrypted peer-to-peer
// transport using mutual TLS 1.3 with Ed25519 certificate pinning, single-use
// pairing codes, per-library authorization, and opt-in LAN discovery.
package peer

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"math/big"
	"os"
	"path/filepath"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// Identity holds one node's persistent Ed25519 TLS 1.3 certificate, its
// public SHA-256 DER fingerprint, and its optional unified 16-hex MyGo NodeID.
type Identity struct {
	NodeID      identity.NodeID
	MyGoNodeID  string
	Certificate tls.Certificate
	CertDER     []byte
	CertSHA256  string
}

// LoadOrCreateIdentity loads <dir>/peer_cert.pem and <dir>/peer_key.pem, or
// generates a fresh Ed25519 self-signed X.509 certificate for nodeID with 0600
// private key permissions.
// Inputs: node data directory dir and nodeID.
// Returns: Identity containing the TLS certificate and SHA-256 fingerprint.
// Notes: keys live outside SQLite so DB snapshots/exports never carry private keys.
func LoadOrCreateIdentity(dir string, nodeID identity.NodeID) (Identity, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return Identity{}, fmt.Errorf("peer: mkdir %s: %w", dir, err)
	}
	certPath := filepath.Join(dir, "peer_cert.pem")
	keyPath := filepath.Join(dir, "peer_key.pem")

	if _, err := os.Stat(certPath); err == nil {
		if _, kerr := os.Stat(keyPath); kerr == nil {
			tlsCert, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err == nil && len(tlsCert.Certificate) > 0 {
				sum := sha256.Sum256(tlsCert.Certificate[0])
				return Identity{
					NodeID:      nodeID,
					Certificate: tlsCert,
					CertDER:     tlsCert.Certificate[0],
					CertSHA256:  hex.EncodeToString(sum[:]),
				}, nil
			}
		}
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return Identity{}, fmt.Errorf("peer: generate ed25519 key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return Identity{}, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   string(nodeID),
			Organization: []string{domain.Current().DataName},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		return Identity{}, fmt.Errorf("peer: create cert: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return Identity{}, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		return Identity{}, err
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return Identity{}, err
	}

	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return Identity{}, err
	}
	sum := sha256.Sum256(der)
	return Identity{
		NodeID:      nodeID,
		Certificate: tlsCert,
		CertDER:     der,
		CertSHA256:  hex.EncodeToString(sum[:]),
	}, nil
}

// CertFingerprintHex returns the lowercase hex SHA-256 fingerprint of rawDER.
func CertFingerprintHex(rawDER []byte) string {
	sum := sha256.Sum256(rawDER)
	return hex.EncodeToString(sum[:])
}
