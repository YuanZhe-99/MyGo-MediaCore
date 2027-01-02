package androidhost

import "testing"

// TestWaitingForMedia distinguishes a buffering player from a deliberate pause or the end of a stream.
func TestWaitingForMedia(t *testing.T) {
	for _, tc := range []struct{ intent, buffering, ended, want bool }{{true, true, false, true}, {false, true, false, false}, {true, false, true, false}, {true, false, false, false}} {
		update := PlaybackUpdate{PlayWhenReady: tc.intent, Buffering: tc.buffering, Ended: tc.ended}
		if update.WaitingForMedia() != tc.want {
			t.Fatalf("unexpected buffering decision for %+v", tc)
		}
	}
}
