package identity

import "testing"

func TestMyGoNodeIDHelpers(t *testing.T) {
	if got := NormalizeMyGoNodeID("E4A9 1C08 7B3D 2F10"); got != "e4a91c087b3d2f10" {
		t.Fatalf("NormalizeMyGoNodeID = %q", got)
	}
	if got := NormalizeMyGoNodeID("mg:e4a9-1c08-7b3d-2f10"); got != "e4a91c087b3d2f10" {
		t.Fatalf("NormalizeMyGoNodeID(mg:) = %q", got)
	}
	if got := FormatMyGoNodeID("e4a91c087b3d2f10"); got != "e4a9 1c08 7b3d 2f10" {
		t.Fatalf("FormatMyGoNodeID = %q", got)
	}
	if !ValidMyGoNodeID("e4a9 1c08 7b3d 2f10") {
		t.Fatal("ValidMyGoNodeID rejected valid 4x4 ID")
	}
	if ValidMyGoNodeID("0000000000000000") || ValidMyGoNodeID("not-a-node-id") || ValidMyGoNodeID("") {
		t.Fatal("ValidMyGoNodeID accepted invalid/zero ID")
	}
	if id, err := LocalMyGoNodeID(); err != nil || id.IsZero() {
		t.Fatalf("LocalMyGoNodeID() = %v, %v", id, err)
	}
}
