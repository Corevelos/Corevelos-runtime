package cubevs

import "testing"

func TestCorevelosProtectedPeerConfiguration(t *testing.T) {
	peers, err := platformProtectedPeers("10.0.0.5,192.168.1.10,10.0.0.5,2001:db8::1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if peers[0] == 0 || peers[1] == 0 || peers[2] != 0 {
		t.Fatalf("expected 2 deduplicated IPv4 peers, got %v", peers[:4])
	}
	if _, err := platformProtectedPeers("not-an-ip"); err == nil {
		t.Fatal("expected invalid peer error")
	}
	if _, err := platformProtectedPeers("0.0.0.0"); err == nil {
		t.Fatal("expected unspecified IP rejection")
	}
}
