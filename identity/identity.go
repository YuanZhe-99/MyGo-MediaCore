// Package identity defines stable identifiers, catalog code
// normalization, and the separation between work, edition, media file, and
// external source identity.
package identity

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// MediaID is the stable 32-character lowercase hex identifier of a work.
// Notes: works with a recognized (namespace, normalized code) derive a
// deterministic MediaID so independent nodes merge the same work without a
// central coordinator; unmatched local works use a random local MediaID.
type MediaID string

// EditionID is the stable 32-character lowercase hex identifier of a specific
// cut or timeline of a work.
// Notes: two editions of the same MediaID never share playback progress blindly.
type EditionID string

// FileID is the stable 32-character lowercase hex identifier of a single media
// file on a node.
// Notes: remote nodes request files only by FileID, never by filesystem path.
type FileID string

// NodeID is the stable 32-character lowercase hex identifier of a node.
type NodeID string

// LibraryID is the stable 32-character lowercase hex identifier of a library on
// a node.
type LibraryID string

// Canonical catalog namespaces.
const (
	NamespaceStandard = "std"
	NamespaceLocal    = "local"
)

// CutKind values describe the timeline category of an Edition.
const (
	CutStandard     = "standard"
	CutDirectorsCut = "directors_cut"
	CutUncut        = "uncut"
	CutSegmented    = "segmented"
	CutOther        = "other"
)

// ParsedCode holds the normalized catalog code extracted from a filename, NFO,
// or user input.
type ParsedCode = domain.ParsedCode

// Work represents the abstract media work shared across editions and nodes.
type Work struct {
	MediaID   MediaID
	Namespace string
	Code      string
	RawCodes  []string
	// DomainMetaJSON is host-defined metadata. It stays outside catalog and peer responses.
	DomainMetaJSON   string `json:"-"`
	Title            string
	TranslatedTitle  string
	StudioID         string
	PublisherID      string
	SeriesID         string
	ReleaseDate      string
	Synopsis         string
	CoverAsset       string
	ReviewState      string
	MetadataRevision int64
	UpdatedAt        time.Time
}

// Edition represents a distinct cut, duration, or segmented release of a Work.
type Edition struct {
	EditionID  EditionID
	MediaID    MediaID
	Label      string
	CutKind    string
	DurationMs int64
	PartCount  int
	UnitKind   string `json:",omitempty"`
	UnitIndex  int    `json:",omitempty"`
	CreatedAt  time.Time
}

// FileRole classifies how a MediaFile relates to its original source.
const (
	FileRoleOriginal      = "original"
	FileRoleAV1Derivative = "av1_derivative"
	FileRoleBackupCopy    = "backup_copy"
	FileRoleOfflineCache  = "offline_cache"
)

// MediaFile represents one concrete media file belonging to an Edition on a
// specific Node and Library.
// Notes: AV1 derivatives set DerivedFromFileID (and OriginFileID for legacy
// compatibility) while sharing MediaID and EditionID. Backup copies set
// OriginFileID and OriginNodeID to prevent ping-pong backup loops.
type MediaFile struct {
	FileID                FileID
	MediaID               MediaID
	EditionID             EditionID
	NodeID                NodeID
	LibraryID             LibraryID
	RootPath              string
	RelPath               string
	ContentHash           string
	SizeBytes             int64
	MtimeNs               int64
	DurationMs            int64
	VideoCodec            string
	AudioCodec            string
	Container             string
	Width                 int
	Height                int
	OriginFileID          FileID
	OriginNodeID          NodeID
	DerivedFromFileID     FileID
	DerivedFromSHA256     string
	DerivedFromSyncFileID FileID
	FileRole              string
	PartNumber            int
	UnitKind              string `json:",omitempty"`
	UnitIndex             int    `json:",omitempty"`
	Available             bool
	UpdatedAt             time.Time
}

// ExternalIdentity records a verified mapping between an external system
// and a local Work/Edition.
type ExternalIdentity struct {
	SourceType     string
	SourceInstance string
	ExternalID     string
	MediaID        MediaID
	EditionID      EditionID
	Confidence     float64
	EvidenceJSON   string
	ImportRevision int64
	UpdatedAt      time.Time
}

// ValidID reports whether s is a canonical 32-character lowercase hex ID.
// Inputs: s, an untrusted ID string from disk, API, or peer input.
// Returns: true only when s has length 32 and contains only '0'-'9' or 'a'-'f'.
func ValidID(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// newRandomID generates a random 128-bit lowercase hex identifier.
func newRandomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("identity: crypto/rand failed: %v", err))
	}
	return hex.EncodeToString(b[:])
}

// NewLocalMediaID returns a fresh random MediaID for a work without a catalog code.
func NewLocalMediaID() MediaID { return MediaID(newRandomID()) }

// NewEditionID returns a fresh random EditionID.
func NewEditionID() EditionID { return EditionID(newRandomID()) }

// NewFileID returns a fresh random FileID.
func NewFileID() FileID { return FileID(newRandomID()) }

// NewNodeID returns a fresh random NodeID.
func NewNodeID() NodeID { return NodeID(newRandomID()) }

// NewLibraryID returns a fresh random LibraryID.
func NewLibraryID() LibraryID { return LibraryID(newRandomID()) }

// LocalMyGoNodeID returns this device's unified 64-bit MyGo NodeID derived via
// MyGo-Network/nodeid (stable across reinstalls and shared with sibling MyGo
// apps, while keeping the existing 32-hex identity.NodeID primary key intact).
// Returns: the non-zero nodeid.NodeID or an error if platform identity is unavailable.
func LocalMyGoNodeID() (nodeid.NodeID, error) {
	return nodeid.LocalNodeID()
}

// NormalizeMyGoNodeID parses raw (bare 16-hex, 4x4 space- or hyphen-grouped,
// or "mg:" prefixed) and returns its canonical 16-character lowercase hex
// encoding, or "" when raw is empty or invalid.
func NormalizeMyGoNodeID(raw string) string {
	id, err := nodeid.Parse(raw)
	if err != nil {
		return ""
	}
	return id.Hex()
}

// FormatMyGoNodeID formats raw as four space-separated 4-hex groups
// ("xxxx xxxx xxxx xxxx"), or "" when raw is empty or invalid.
func FormatMyGoNodeID(raw string) string {
	return nodeid.FormatHex(raw)
}

// ValidMyGoNodeID reports whether raw parses as a non-zero unified 64-bit MyGo NodeID.
func ValidMyGoNodeID(raw string) bool {
	_, err := nodeid.Parse(raw)
	return err == nil
}

// MediaIDForCode derives the deterministic MediaID for a canonical namespace
// and normalized catalog code.
// Inputs: namespace (non-empty, not "local") and normalizedCode (non-empty).
// Returns: a 32-character lowercase hex MediaID or an error if inputs are invalid.
// Notes: independent nodes compute identical MediaIDs for the same work without
// a central server.
func MediaIDForCode(namespace, normalizedCode string) (MediaID, error) {
	ns := strings.TrimSpace(strings.ToLower(namespace))
	code := strings.TrimSpace(strings.ToUpper(normalizedCode))
	if ns == "" || ns == NamespaceLocal || code == "" {
		return "", errors.New("identity: deterministic MediaID requires a non-local namespace and non-empty code")
	}
	sum := sha256.Sum256([]byte(domain.Current().WorkHashPrefix + ns + ":" + code))
	return MediaID(hex.EncodeToString(sum[:16])), nil
}

// TimelineToleranceMs returns the allowed duration difference in milliseconds
// when comparing two encodes of the same timeline: clamp(min(aMs, bMs)/200,
// 5000, 30000) (0.5% of the shorter duration, clamped to [5s, 30s]).
func TimelineToleranceMs(aMs, bMs int64) int64 {
	shorter := aMs
	if bMs < shorter {
		shorter = bMs
	}
	tol := shorter / 200
	if tol < 5000 {
		return 5000
	}
	if tol > 30000 {
		return 30000
	}
	return tol
}

// TimelineProfile stores opaque host timeline markers.
type TimelineProfile = domain.TimelineProfile

// ReleaseTraits carries non-timeline presentation flags.
type ReleaseTraits = domain.ReleaseTraits

// FileIdentity carries the normalized identity fields used by SameReencode to
// decide whether two media files represent different encodes of the same cut.
type FileIdentity struct {
	MediaID    MediaID
	Namespace  string
	Code       string
	FileName   string
	CutKind    string
	PartNumber int
	PartCount  int
	DurationMs int64
}

// FormatPartTag formats a positive multi-part index as a canonical lowercase
// part suffix tag (e.g. 1 -> "cd1", 2 -> "cd2"), or "" when part <= 0.
func FormatPartTag(part int) string {
	if part <= 0 {
		return ""
	}
	return fmt.Sprintf("cd%d", part)
}

// SameTimeline reports whether two editions are compatible for playback resume.
// Inputs: a and b, two Edition records.
// Returns: true if they share EditionID, or share MediaID with matching CutKind,
// PartCount, compatible ExtractTimelineProfile on Label (when both labels are
// non-empty), and known durations within TimelineToleranceMs.
// Notes: identical MediaID or catalog code alone never implies the same timeline.
func SameTimeline(a, b Edition) bool {
	if a.EditionID != "" && a.EditionID == b.EditionID {
		if a.MediaID != "" && b.MediaID != "" && a.MediaID != b.MediaID {
			return false
		}
		return true
	}
	if a.MediaID == "" || a.MediaID != b.MediaID {
		return false
	}
	if a.CutKind == "" || a.CutKind != b.CutKind {
		return false
	}
	if a.Label != "" && b.Label != "" && ExtractTimelineProfile(a.Label) != ExtractTimelineProfile(b.Label) {
		return false
	}
	pa, pb := a.PartCount, b.PartCount
	if pa <= 0 {
		pa = 1
	}
	if pb <= 0 {
		pb = 1
	}
	if pa != pb {
		return false
	}
	if a.DurationMs <= 0 || b.DurationMs <= 0 {
		return false
	}
	diff := a.DurationMs - b.DurationMs
	if diff < 0 {
		diff = -diff
	}
	return diff <= TimelineToleranceMs(a.DurationMs, b.DurationMs)
}

// SameReencode reports whether a and b represent different encodings of the
// same cut and part slot (e.g. H.264 vs AV1, MP4 vs MKV, minor duration jitter).
// Returns: true only when both durations are positive and within
// TimelineToleranceMs, PartNumber and normalized PartCount match, CutKind does
// not conflict, ExtractTimelineProfile(FileName) matches strictly, and both sides
// share either the same non-local MediaID or the same non-empty normalized
// local stem.
func SameReencode(a, b FileIdentity) bool {
	if a.DurationMs <= 0 || b.DurationMs <= 0 {
		return false
	}
	if a.PartNumber != b.PartNumber {
		return false
	}
	pa, pb := a.PartCount, b.PartCount
	if pa <= 0 {
		pa = 1
	}
	if pb <= 0 {
		pb = 1
	}
	if pa != pb {
		return false
	}
	if a.CutKind != "" && b.CutKind != "" && a.CutKind != b.CutKind {
		return false
	}
	if ExtractTimelineProfile(a.FileName) != ExtractTimelineProfile(b.FileName) {
		return false
	}
	if a.Namespace == NamespaceLocal && b.Namespace == NamespaceLocal {
		stem := NormalizeLocalStem(a.FileName)
		if stem == "" || stem != NormalizeLocalStem(b.FileName) {
			return false
		}
	} else if a.Namespace != NamespaceLocal && b.Namespace != NamespaceLocal {
		if a.MediaID == "" || a.MediaID != b.MediaID {
			return false
		}
	} else {
		return false
	}
	diff := a.DurationMs - b.DurationMs
	if diff < 0 {
		diff = -diff
	}
	return diff <= TimelineToleranceMs(a.DurationMs, b.DurationMs)
}

// ExtractTimelineProfile classifies a release with the host policy.
func ExtractTimelineProfile(name string) TimelineProfile { return domain.Current().Profile(name) }

// ExtractReleaseTraits returns supplemental host labels.
func ExtractReleaseTraits(name string) ReleaseTraits { return domain.Current().Traits(name) }

// CutKindForProfile resolves the persisted edition category.
func CutKindForProfile(p TimelineProfile) string { return domain.Current().Kind(p) }

// NormalizeLocalStem returns the host's safe matching key for a codeless file.
func NormalizeLocalStem(name string) string { return domain.Current().Stem(name) }

// ParseCode delegates catalog recognition to the host.
func ParseCode(raw string) ParsedCode { return domain.Current().Parse(raw) }

// ParseCodeFromRelPath resolves a key within a root-relative file path.
func ParseCodeFromRelPath(path string) (ParsedCode, bool) { return domain.Current().ParsePath(path) }
