package watchparty

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/YuanZhe-99/MyGo-Network/dialer"
)

// Invitation is a private one-use credential. Deliver it intact over a trusted
// channel. Confirm the sender and destination before opening a connection.
type Invitation struct {
	Version                      int    `json:"version"`
	SessionID                    string `json:"sessionID"`
	Address, Certificate, Secret string
}

// request contains the sender's last observed control order and a per-client serial.
type request struct {
	Version        int    `json:"version"`
	SessionID      string `json:"sessionID"`
	Epoch          uint64 `json:"epoch"`
	Seq            uint64 `json:"seq"`
	CommandID      string `json:"commandID"`
	Serial         uint64
	Op, ID, Secret string
	Capabilities   Permissions
	Command        Command
}

// reply contains one authoritative snapshot and any effects for this recipient.
type reply struct {
	Snapshot
	ID               string
	Elapsed, Sampled time.Duration
	Sample           Sample
	SampleFrom       Binding
	SeekTo           *time.Duration
	SeekFrom         Binding
}

// certificate generates a new in-memory identity unrelated to any paired device.
func certificate() (tls.Certificate, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"watch.invalid"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(7 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

// Listen opens an independent TLS 1.3 listener at a concrete IP and port.
// Port zero chooses a free port. Always close the host on exit or lock.
func Listen(address string) (*Host, error) {
	addr, err := netip.ParseAddrPort(address)
	if err != nil || addr.Addr().IsUnspecified() || addr.Addr().IsMulticast() {
		return nil, ErrDenied
	}
	cert, err := certificate()
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	id := rand.Text()
	all := Permissions{Control: true, Seek: true}
	h := &Host{
		started: time.Now(), done: make(chan struct{}), invites: make(map[string]time.Time),
		members: map[string]*participant{id: {Member: Member{Capabilities: all, Granted: all}}},
		state:   Snapshot{Version: Version, SessionID: rand.Text(), Epoch: 1},
	}
	h.Owner = &Client{host: h, id: id, current: h.state, started: h.started}
	h.base = Invitation{Version: Version, SessionID: h.state.SessionID, Address: ln.Addr().String(), Certificate: base64.RawURLEncoding.EncodeToString(cert.Certificate[0])}
	h.server = &http.Server{Handler: http.HandlerFunc(h.serve), ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0)}
	config := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert, SessionTicketsDisabled: true}
	h.expiry = time.AfterFunc(6*time.Hour, h.Close)
	go func() {
		defer close(h.done)
		_ = h.server.Serve(tls.NewListener(ln, config))
	}()
	return h, nil
}

// Close ends the session, invalidates all credentials and releases the listener.
func (h *Host) Close() {
	h.mu.Lock()
	h.closed = true
	clear(h.invites)
	clear(h.members)
	h.mu.Unlock()
	h.expiry.Stop()
	_ = h.server.Close()
	<-h.done
}

// serve binds the request to the key proven during the TLS handshake. The
// invitation authenticates the key on join. Subsequent calls require that key.
func (h *Host) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.RequestURI() != "/watch/v1" || r.TLS == nil || len(r.TLS.PeerCertificates) != 1 {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	var req request
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	out, err := h.exchange(req, sha256.Sum256(r.TLS.PeerCertificates[0].Raw))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	switch err {
	case ErrStale:
		w.WriteHeader(http.StatusConflict)
	case ErrDenied:
		w.WriteHeader(http.StatusForbidden)
	}
	_ = json.NewEncoder(w).Encode(out)
}

// connect redeems an invitation over a dedicated, server-pinned TLS connection.
func connect(ctx context.Context, v Invitation, caps Permissions, op string) (*Client, error) {
	address, err := netip.ParseAddrPort(v.Address)
	if v.Version != Version || err != nil || address.Port() == 0 || address.Addr().IsUnspecified() || address.Addr().IsMulticast() || len(v.Secret) < 26 || len(v.Secret) > 128 || len(v.SessionID) < 26 || len(v.SessionID) > 128 || len(v.Certificate) > 2048 {
		return nil, ErrDenied
	}
	der, err := base64.RawURLEncoding.DecodeString(v.Certificate)
	if err != nil {
		return nil, ErrDenied
	}
	server, err := x509.ParseCertificate(der)
	if err != nil || server.IsCA {
		return nil, ErrDenied
	}
	roots := x509.NewCertPool()
	roots.AddCert(server)
	cert, err := certificate()
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		DialContext:     dialer.New(dialer.Config{}).DialContext,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: roots, ServerName: "watch.invalid"},
		IdleConnTimeout: 10 * time.Second, MaxConnsPerHost: 1, MaxResponseHeaderBytes: 4096,
	}
	c := &Client{started: time.Now(), endpoint: "https://" + v.Address + "/watch/v1", http: &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	c.current.SessionID = v.SessionID
	_, err = c.call(ctx, request{Op: op, Secret: v.Secret, Capabilities: caps})
	if err != nil || op == "decline" {
		transport.CloseIdleConnections()
		return nil, err
	}
	return c, nil
}

// remote exchanges one bounded control envelope without sending secrets in URLs.
func (c *Client) remote(ctx context.Context, r request) (reply, error) {
	body, err := json.Marshal(r)
	if err != nil {
		return reply{}, ErrDenied
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return reply{}, ErrOffline
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return reply{}, ctx.Err()
		}
		return reply{}, ErrOffline
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusConflict:
		err = ErrStale
	case http.StatusForbidden:
		err = ErrDenied
	default:
		return reply{}, ErrDenied
	}
	var out reply
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16385))
	if readErr != nil || len(data) > 16384 || json.Unmarshal(data, &out) != nil {
		return reply{}, ErrOffline
	}
	return out, err
}
