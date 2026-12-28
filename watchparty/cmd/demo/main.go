// Command demo runs three headless players on independent, synthetic local media.
// Only test orchestration and initial invitation delivery use standard I/O.
// All membership, status and control messages use the watchparty TLS listener.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/watchparty"
)

const (
	fps    = 10
	pixels = 80 * 48
)

// player keeps all decoded frames and its private viewing history in one process.
type player struct {
	client  *watchparty.Client
	frames  []byte
	frame   int
	history []uint32
	playing bool
	cut     uint32
}

// load generates an independently encoded file and decodes the short clip into
// grayscale frames. The third viewer has a thirty-second lead-in and resumes past it.
func load(ctx context.Context, role string) (*player, error) {
	dir, err := os.MkdirTemp("", "watchparty-demo-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "clip.mkv")
	p := &player{cut: 1}
	codec, filter := "ffv1", "testsrc2=size=80x48:rate=10:duration=8"
	switch role {
	case "guest":
		codec = "mpeg4"
	case "alternate":
		filter += ",tpad=start_duration=30"
		p.cut, p.frame = 2, 30*fps
	}
	encode := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", filter, "-c:v", codec, "-threads", "1", path)
	encode.Stderr = os.Stderr
	if err := encode.Run(); err != nil {
		return nil, err
	}
	decode := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-i", path, "-threads", "1", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1")
	decode.Stderr = os.Stderr
	p.frames, err = decode.Output()
	if err != nil {
		return nil, err
	}
	if len(p.frames) != (p.frame+8*fps)*pixels {
		return nil, errors.New("unexpected decoded frame count")
	}
	return p, nil
}

// step applies a control or snapshot then renders two paced frames to a checksum sink.
// Playback and position continue locally while the participant is disconnected.
func (p *player) step(ctx context.Context, action string) error {
	c := p.client
	cmd := watchparty.Command{Action: watchparty.Action(action), ItemToken: c.Current().ItemToken}
	var u watchparty.Update
	var err error
	switch action {
	case "disconnect":
		c.Disconnect()
	case "resume":
		u, err = c.Reconnect(ctx)
	case "next":
		u, err = c.Next(ctx)
	case "leave":
		return c.Leave(ctx)
	default:
		if cmd.Action == watchparty.Ready {
			cmd.Binding = watchparty.Binding{Timeline: p.cut, Segment: 1, Follow: true}
		}
		u, err = c.Send(ctx, cmd)
	}
	if err != nil {
		return err
	}
	if action != "disconnect" {
		p.playing = u.Playing && u.LocalReady
		if u.SeekTo != nil {
			p.frame = int(*u.SeekTo / (time.Second / fps))
		}
	}
	if !p.playing {
		return nil
	}
	tick := time.NewTicker(time.Second / fps)
	defer tick.Stop()
	for range 2 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		start := p.frame * pixels
		if start < 0 || start+pixels > len(p.frames) {
			return io.ErrUnexpectedEOF
		}
		p.history = append(p.history, crc32.ChecksumIEEE(p.frames[start:start+pixels]))
		p.frame++
	}
	return nil
}

// report contains only synthetic test measurements for the parent process.
type report struct {
	ID              string
	Frame, Rendered int
	Playing         bool
}

// viewer accepts an invitation privately via stdin and drives its own player.
func viewer(ctx context.Context, role string) error {
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var invite watchparty.Invitation
	if err := in.Decode(&invite); err != nil {
		return err
	}
	p, err := load(ctx, role)
	if err != nil {
		return err
	}
	p.client, err = watchparty.Join(ctx, invite, watchparty.Permissions{Control: role == "guest"})
	if err != nil {
		return err
	}
	defer p.client.Disconnect()
	for {
		var action string
		if err := in.Decode(&action); err != nil {
			return err
		}
		if err := p.step(ctx, action); err != nil {
			return err
		}
		if err := out.Encode(report{p.client.ID(), p.frame, len(p.history), p.playing}); err != nil {
			return err
		}
		if action == "leave" {
			return nil
		}
	}
}

// remote owns one local child process and its test coordination pipes.
type remote struct {
	cmd *exec.Cmd
	w   io.WriteCloser
	in  *json.Decoder
}

// start passes a fresh invitation to one independent player without command-line secrets.
func start(ctx context.Context, h *watchparty.Host, role string) (*remote, error) {
	v, err := h.Invite(time.Minute)
	if err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, role)
	cmd.Stderr = os.Stderr
	w, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	r, err := cmd.StdoutPipe()
	if err != nil {
		w.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		w.Close()
		r.Close()
		return nil, err
	}
	child := &remote{cmd, w, json.NewDecoder(r)}
	if err := json.NewEncoder(w).Encode(v); err != nil {
		child.close()
		return nil, err
	}
	return child, nil
}

// close releases the pipes and reaps the child on both success and early return.
func (r *remote) close() {
	r.w.Close()
	if r.cmd.ProcessState == nil {
		_ = r.cmd.Wait()
	}
}

// check directs one local test step and verifies the independent decoder position.
func (r *remote) check(action string, frame, rendered int, playing bool) (string, error) {
	if err := json.NewEncoder(r.w).Encode(action); err != nil {
		return "", err
	}
	var result report
	if err := r.in.Decode(&result); err != nil {
		return "", err
	}
	if result.Frame != frame || result.Rendered != rendered || result.Playing != playing {
		return "", fmt.Errorf("%s: frame %d, rendered %d, playing %v", action, result.Frame, result.Rendered, result.Playing)
	}
	return result.ID, nil
}

// demo drives a three-player scenario, checking local histories after every change.
func demo(ctx context.Context) error {
	owner, err := load(ctx, "owner")
	if err != nil {
		return err
	}
	h, err := watchparty.Listen("127.0.0.1:0")
	if err != nil {
		return err
	}
	defer h.Close()
	owner.client = h.Owner
	if err := owner.step(ctx, "select"); err != nil {
		return err
	}
	if err := owner.step(ctx, "ready"); err != nil {
		return err
	}
	b, err := start(ctx, h, "guest")
	if err != nil {
		return err
	}
	defer b.close()
	c, err := start(ctx, h, "alternate")
	if err != nil {
		return err
	}
	defer c.close()
	id, err := b.check("ready", 0, 0, false)
	if err != nil {
		return err
	}
	if _, err := c.check("ready", 300, 0, false); err != nil {
		return err
	}
	if err := h.Grant(id, watchparty.Permissions{Control: true}); err != nil {
		return err
	}
	if err := owner.step(ctx, "next"); err != nil {
		return err
	}
	if err := owner.step(ctx, "play"); err != nil {
		return err
	}
	if _, err := b.check("next", 2, 2, true); err != nil {
		return err
	}
	if _, err := c.check("next", 302, 2, true); err != nil {
		return err
	}
	if _, err := b.check("pause", 2, 2, false); err != nil {
		return err
	}
	if _, err := c.check("next", 302, 2, false); err != nil {
		return err
	}
	if err := owner.step(ctx, "next"); err != nil {
		return err
	}
	if owner.playing || owner.frame != 2 {
		return errors.New("guest pause lost")
	}
	if err := owner.step(ctx, "play"); err != nil {
		return err
	}
	if _, err := b.check("next", 4, 4, true); err != nil {
		return err
	}
	if _, err := c.check("next", 304, 4, true); err != nil {
		return err
	}
	if _, err := b.check("disconnect", 6, 6, true); err != nil {
		return err
	}
	if err := owner.step(ctx, "seek"); err != nil {
		return err
	}
	if _, err := b.check("resume", 8, 8, true); err != nil {
		return err
	}
	if err := owner.step(ctx, "seek"); err != nil {
		return err
	}
	if _, err := b.check("next", 2, 10, true); err != nil {
		return err
	}
	if _, err := c.check("next", 306, 6, true); err != nil {
		return err
	}
	if _, err := b.check("leave", 2, 10, true); err != nil {
		return err
	}
	if _, err := c.check("leave", 306, 6, true); err != nil {
		return err
	}
	for _, child := range []*remote{b, c} {
		if err := child.cmd.Wait(); err != nil {
			return err
		}
	}
	u, err := h.Owner.Next(ctx)
	if err != nil {
		return err
	}
	if len(u.Members) != 1 || len(owner.history) != 8 || owner.history[0] != owner.history[6] || owner.history[0] == owner.history[1] {
		return errors.New("unexpected membership or local frame history")
	}
	fmt.Println("Three players finished. Rendered 8, 10 and 6 frames. Guest pause, offline playback, reconnect, selective rewind and departure passed.")
	return nil
}

// run selects the initiating process or one of the two synthetic viewers.
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if len(os.Args) == 2 && (os.Args[1] == "guest" || os.Args[1] == "alternate") {
		return viewer(ctx, os.Args[1])
	}
	return demo(ctx)
}

// main reports the result without recording invitations or session details.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
