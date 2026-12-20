package download

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"time"
)

// androidRoots converts Android's public system CA directory to a private PEM cache for aria2.
// Inputs: directories ordered by system preference, a clock for the seven-day refresh interval.
func androidRoots(dir string, dirs []string, now time.Time) (string, error) {
	path := filepath.Join(dir, "android_cacerts.pem")
	if fi, e := os.Lstat(path); e == nil && fi.Mode().IsRegular() && fi.Size() > 0 && fi.Size() <= 8<<20 && now.Sub(fi.ModTime()) >= 0 && now.Sub(fi.ModTime()) < 7*24*time.Hour {
		if b, e := os.ReadFile(path); e == nil && x509.NewCertPool().AppendCertsFromPEM(b) {
			return path, nil
		}
	}
	var buf bytes.Buffer
	for _, d := range dirs {
		entries, e := os.ReadDir(d)
		if e != nil {
			continue
		}
		for _, f := range entries {
			if !f.Type().IsRegular() {
				continue
			}
			raw, e := os.ReadFile(filepath.Join(d, f.Name()))
			if e != nil {
				continue
			}
			if block, _ := pem.Decode(raw); block != nil {
				raw = block.Bytes
			}
			if _, e = x509.ParseCertificate(raw); e != nil {
				continue
			}
			_ = pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: raw})
		}
		if buf.Len() > 0 {
			break
		}
	}
	if buf.Len() == 0 {
		return "", ErrEngine
	}
	file, e := os.CreateTemp(dir, ".roots-*")
	if e != nil {
		return "", ErrStorage
	}
	defer os.Remove(file.Name())
	_, e = file.Write(buf.Bytes())
	closeErr := file.Close()
	if e != nil || closeErr != nil || os.Rename(file.Name(), path) != nil {
		return "", ErrStorage
	}
	return path, nil
}
