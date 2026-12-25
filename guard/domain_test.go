// Package guard checks repository boundaries without importing application code.
package guard

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoDomainLeak scans names and UTF-8 source, including untracked new files.
// Notes: fingerprints keep product terms out of this repository. Review new
// adapters separately since a finite dictionary cannot classify semantics.
func TestNoDomainLeak(t *testing.T) {
	denied := map[int]map[[32]byte]bool{}
	for _, entry := range []struct {
		size int
		sum  string
	}{
		{5, "85356064d03872ac4bed179b8bbe8318ab67a9626be55d0d72288ee14e165265"},
		{10, "a0496fb070c15b52100d7f18e47bbb2f5d451353f872dec332b6a9020f008fa5"},
		{5, "4fcfdc26d3434a8f047a94370cac6266afb5643c4b49aaeef9f1345f5aeba1d1"},
		{6, "b89b56a59eb2f8766495d8f0640a62835871fca79f4b9de6ca4a6d1392626e84"},
		{10, "19553a9d995d729a74eac59fe0719fc39bbf8f4080beb763057ebcf6fdbb572e"},
		{4, "aa16bb3c31f3781997b0769b83fd53a4d4db1254c7a804f89a0d50d02eb72bb6"},
		{7, "b5d9c4172f29c5b797383a1012d3cbb843430c0c22f013423c644a55622f5c0d"},
		{7, "4d9128c239659d26be113a172390894cde5f0718d2eec4e2186673b0e775f4e4"},
		{10, "5edf24aecd6cca07eb066819466af351a7064e925fddae726306dad0cbfe7f98"},
		{3, "7bc43ae8cb504dcf6c0a77676fc6597eb78955e38cd7f24989785656efe6563f"},
		{6, "18e554f0d70996ee87e68c6c450ced4138287897741837be4c75999d77c38879"},
		{9, "9efe7b9772670b8124c93467c969776505c71d707acdcf2f947a1aeeed34963a"},
		{9, "db25b1e6046726556952ca2c4a616a472e0cd8603242fc3e66ba0bdeb9c74ff3"},
		{10, "0a16d62017ece5929699a5b293c1ba4d06d264674cb4c8480507f21ced5eccc7"},
		{10, "edbfe079e5e0f8485aad71278bf717b3e71ef2a18500760cde1a53384b9116a2"},
		{8, "28d81f2e7f99e2f862924d4748a4b71c4fd94e3ec26e0c6da17ce1252992af68"},
		{9, "ca3075b54c3a2900fb2ddd2d3d3797b59bb52dc85dca293d1476c9f0744a7648"},
		{12, "e759db50cf3cb2ea04eb1697fb33669f9dc6f02edcb7af27b0ecf58cea677ba0"},
		{9, "ffca2833430abf79cf138fc4bcc1a709ac06ddba9b85c917850078c7e08e5dd6"},
		{7, "fd8d0fdd909ef66727e0c987ddae5ef42d92e1e1df683f1b1a4bf35684b4bbcf"},
		{7, "bd8002d41ee220335dd4d42b5fffd9906e67575813de40071f1b7c510af0abdf"},
		{6, "c8073af716b89b1d991c0b0c747241a3e1b5e97643a34d17e873bd0d3bbe0d71"},
		{5, "5c9831693147c28598f272b024f1e2168be27b0722ee8080e993a19e31a74953"},
		{5, "e9094ca29e5064e6e8523ef89c8d53ca336184c68e14487c037d3d70ca19ab68"},
		{8, "30a44211d994404128f73eede2f9e412456790ce8b7c9998a5ead0c3d1ea2902"},
		{7, "2abcc868cccacc2187c3f525f66c6b2029d8d157d71a8e054beda2b07865d051"},
		{6, "be179a724930e03ad90b7e0fe15af3da9797c048aec930d9330685aa3226b385"},
		{5, "b4acfdd7615f15277cd758006a2f0981a91713756c0178af76ed671c1d5765bc"},
		{9, "d03138a786d85ae7fcb350fe7425af9f721569ae6513fb9ee670b26f14f07ccc"},
		{6, "25c440e04eed225f93db21489f36ead0bf75d19cf2dae76c6edaaf7ba494172e"},
		{7, "fa37129d84ec96f2da1f0cc81a37a290248a3ebbb9893ab6dfe1324577683dbe"},
		{5, "9f35774d3ba8a67cab6446c2bce8616af7e31a99577877bb48df2c77d8ee6a57"},
		{5, "e7deac0bb4a5c72e4bae000544e3bbed902f87752ea82239876360334c322215"},
		{8, "379faba217fe881ba2e26d48aa1bcf10789d9c227e073676fa20119452cbf81e"},
		{7, "8dc1d10e8a15897cce36831a5a6023a4adc34abbeb083cd27d097a10c14e3c36"},
		{9, "6762a95147f6493a22525a6867671edb50826e7429b5f2235ef8fb960443bff9"},
		{12, "6fa789da8a3fcb6286f3085fda5d6ade728d7f660def09de7bdfbbc2fe7b4f59"},
		{5, "19bd35503fc3939c86269f5adc062a1c77c19434d99b919ccbe4ce95e725fed4"},
		{4, "3100486406b39efc3f3d3565bc97cc3b9e2d7b6e3427b194f4442ef4beb05b41"},
	} {
		b, err := hex.DecodeString(entry.sum)
		if err != nil || len(b) != 32 {
			t.Fatal("invalid guard entry")
		}
		if denied[entry.size] == nil {
			denied[entry.size] = map[[32]byte]bool{}
		}
		denied[entry.size][[32]byte(b)] = true
	}
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".mygo", ".dev", "build", "dist":
				return fs.SkipDir
			}
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			t.Errorf("unexpected link %s", path)
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := []byte(strings.ToLower(path + "\n" + string(data)))
		for size, hashes := range denied {
			for i := 0; i+size <= len(text); i++ {
				if hashes[sha256.Sum256(text[i:i+size])] {
					t.Errorf("application-specific content in %s at offset %d", path, i)
					return nil
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
