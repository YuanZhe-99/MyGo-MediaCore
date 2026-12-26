package backup

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	encSaltLen     = 16
	encNoncePrefix = 8
	encChunkSize   = 1 << 20 // 1 MiB plaintext frames
	encPBKDF2Iter  = 210_000 // strong PBKDF2-HMAC-SHA256 without stalling interactive export
)

var (
	// ErrPassphraseRequired reports that a backup archive is encrypted and no
	// passphrase was provided.
	ErrPassphraseRequired = errors.New("backup: passphrase required for encrypted archive")
	// ErrInvalidPassphrase reports that decryption or authentication failed
	// because the passphrase is wrong or the archive was tampered with.
	ErrInvalidPassphrase = errors.New("backup: invalid passphrase or corrupted encrypted archive")
)

// MetadataExportReport summarizes a locally exported library metadata archive.
type MetadataExportReport struct {
	Path            string `json:"path"`
	SHA256          string `json:"sha256"`
	SizeBytes       int64  `json:"sizeBytes"`
	Encrypted       bool   `json:"encrypted"`
	IncludeUserdata bool   `json:"includeUserdata"`
}

// IsEncryptedBundle reports whether path begins with Media Core's MCORENC1
// authenticated-encryption header.
func IsEncryptedBundle(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	var hdr [8]byte
	n, err := io.ReadFull(f, hdr[:])
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || n < 8 {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return string(hdr[:]) == domain.Current().BundleMagic, nil
}

// EncryptFile encrypts srcPath into dstPath using streaming chunked AES-256-GCM
// keyed by PBKDF2-HMAC-SHA256(passphrase, salt). Each frame binds its sequence
// index and final-chunk marker as associated data to prevent reordering or
// truncation.
func EncryptFile(srcPath, dstPath, passphrase string) error {
	if passphrase == "" {
		return ErrPassphraseRequired
	}
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()

	var salt [encSaltLen]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return err
	}
	var prefix [encNoncePrefix]byte
	if _, err := rand.Read(prefix[:]); err != nil {
		return err
	}
	key, err := pbkdf2.Key(sha256.New, passphrase, salt[:], encPBKDF2Iter, 32)
	if err != nil {
		return err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	fail := func(e error) error {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return e
	}
	if _, err := out.Write([]byte(domain.Current().BundleMagic)); err != nil {
		return fail(err)
	}
	if _, err := out.Write(salt[:]); err != nil {
		return fail(err)
	}
	if _, err := out.Write(prefix[:]); err != nil {
		return fail(err)
	}

	buf := make([]byte, encChunkSize)
	var seq uint32
	for {
		n, rerr := io.ReadFull(in, buf)
		isFinal := rerr == io.EOF || rerr == io.ErrUnexpectedEOF
		if rerr != nil && !isFinal {
			return fail(rerr)
		}
		var nonce [12]byte
		copy(nonce[:encNoncePrefix], prefix[:])
		binary.BigEndian.PutUint32(nonce[encNoncePrefix:], seq)
		var aad [5]byte
		binary.BigEndian.PutUint32(aad[:4], seq)
		if isFinal {
			aad[4] = 1
		}
		ct := gcm.Seal(nil, nonce[:], buf[:n], aad[:])
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(ct)))
		if _, err := out.Write(lenBuf[:]); err != nil {
			return fail(err)
		}
		if _, err := out.Write(ct); err != nil {
			return fail(err)
		}
		seq++
		if isFinal {
			break
		}
		if seq == 0 {
			return fail(errors.New("backup: file exceeds encrypted archive frame limit"))
		}
	}
	if err := out.Sync(); err != nil {
		return fail(err)
	}
	return out.Close()
}

// DecryptFile verifies and decrypts a MCORENC1 archive from srcPath to dstPath.
// Returns ErrPassphraseRequired or ErrInvalidPassphrase on failure.
func DecryptFile(srcPath, dstPath, passphrase string) error {
	if passphrase == "" {
		return ErrPassphraseRequired
	}
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()

	var hdr [8 + encSaltLen + encNoncePrefix]byte
	if _, err := io.ReadFull(in, hdr[:]); err != nil {
		return ErrInvalidPassphrase
	}
	if string(hdr[:8]) != domain.Current().BundleMagic {
		return ErrInvalidPassphrase
	}
	salt := hdr[8 : 8+encSaltLen]
	prefix := hdr[8+encSaltLen:]
	key, err := pbkdf2.Key(sha256.New, passphrase, salt, encPBKDF2Iter, 32)
	if err != nil {
		return err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	fail := func(e error) error {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return e
	}

	maxFrame := uint32(encChunkSize + gcm.Overhead())
	var seq uint32
	for {
		var lenBuf [4]byte
		if _, err := io.ReadFull(in, lenBuf[:]); err != nil {
			return fail(ErrInvalidPassphrase)
		}
		frameLen := binary.BigEndian.Uint32(lenBuf[:])
		if frameLen < uint32(gcm.Overhead()) || frameLen > maxFrame {
			return fail(ErrInvalidPassphrase)
		}
		ct := make([]byte, frameLen)
		if _, err := io.ReadFull(in, ct); err != nil {
			return fail(ErrInvalidPassphrase)
		}
		var nonce [12]byte
		copy(nonce[:encNoncePrefix], prefix)
		binary.BigEndian.PutUint32(nonce[encNoncePrefix:], seq)

		var aadMid [5]byte
		binary.BigEndian.PutUint32(aadMid[:4], seq)
		pt, err := gcm.Open(nil, nonce[:], ct, aadMid[:])
		isFinal := false
		if err != nil {
			aadMid[4] = 1
			pt, err = gcm.Open(nil, nonce[:], ct, aadMid[:])
			if err != nil {
				return fail(ErrInvalidPassphrase)
			}
			isFinal = true
		}
		if _, err := out.Write(pt); err != nil {
			return fail(err)
		}
		seq++
		if isFinal {
			// Ensure no trailing unauthenticated bytes follow the final frame.
			var extra [1]byte
			if n, _ := in.Read(extra[:]); n > 0 {
				return fail(ErrInvalidPassphrase)
			}
			break
		}
	}
	if err := out.Sync(); err != nil {
		return fail(err)
	}
	return out.Close()
}

// ExportMetadataBundle writes a strictly single-library, host-path-sanitized
// metadata archive (.tar.gz, or AES-256-GCM encrypted when passphrase is
// non-empty) to destPath without clobbering existing files unless overwrite is true.
func ExportMetadataBundle(ctx context.Context, store *storage.Store, libraryID identity.LibraryID, destPath string, includeUserdata bool, passphrase string, overwrite bool) (MetadataExportReport, error) {
	destPath = filepath.Clean(strings.TrimSpace(destPath))
	if destPath == "" {
		return MetadataExportReport{}, errors.New("backup: destination path is required")
	}
	if !overwrite {
		if _, err := os.Lstat(destPath); err == nil {
			return MetadataExportReport{}, fmt.Errorf("backup: destination %s already exists: %w", filepath.Base(destPath), os.ErrExist)
		}
	}
	bundlePath, bundleHash, bundleSize, cleanup, err := buildMetadataBundle(ctx, store, libraryID, includeUserdata)
	if err != nil {
		return MetadataExportReport{}, err
	}
	defer cleanup()

	src := bundlePath
	encrypted := false
	if passphrase != "" {
		encPath := bundlePath + ".enc"
		if err := EncryptFile(bundlePath, encPath, passphrase); err != nil {
			return MetadataExportReport{}, err
		}
		st, err := os.Stat(encPath)
		if err != nil {
			return MetadataExportReport{}, err
		}
		h, err := probe.HashFile(ctx, encPath)
		if err != nil {
			return MetadataExportReport{}, err
		}
		src = encPath
		bundleHash = h
		bundleSize = st.Size()
		encrypted = true
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
		return MetadataExportReport{}, err
	}
	if overwrite {
		tmp := destPath + domain.Hidden("export.tmp")
		_ = os.Remove(tmp)
		if _, err := safefs.StageCopyNoOverwrite(ctx, src, tmp, bundleHash); err != nil {
			_ = os.Remove(tmp)
			return MetadataExportReport{}, err
		}
		if err := os.Rename(tmp, destPath); err != nil {
			_ = os.Remove(tmp)
			return MetadataExportReport{}, err
		}
	} else {
		if _, err := safefs.StageCopyNoOverwrite(ctx, src, destPath, bundleHash); err != nil {
			return MetadataExportReport{}, err
		}
	}
	return MetadataExportReport{
		Path:            destPath,
		SHA256:          bundleHash,
		SizeBytes:       bundleSize,
		Encrypted:       encrypted,
		IncludeUserdata: includeUserdata,
	}, nil
}

// ImportMetadataBundle verifies and restores a local metadata archive (.tar.gz
// or MCORENC1 encrypted archive) into store, rebinding portable root://N paths
// to targetRoot.
func ImportMetadataBundle(ctx context.Context, store *storage.Store, bundlePath, targetRoot string, restoreUserdata bool, passphrase string) (MetadataRestoreReport, error) {
	enc, err := IsEncryptedBundle(bundlePath)
	if err != nil {
		return MetadataRestoreReport{}, err
	}
	plainPath := bundlePath
	if enc {
		tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-meta-dec-*")
		if err != nil {
			return MetadataRestoreReport{}, err
		}
		defer os.RemoveAll(tmpDir)
		plainPath = filepath.Join(tmpDir, "bundle.tar.gz")
		if err := DecryptFile(bundlePath, plainPath, passphrase); err != nil {
			return MetadataRestoreReport{}, err
		}
	}
	return RestoreMetadataBundle(ctx, plainPath, store, targetRoot, restoreUserdata)
}

// PreviewMirrorDelete returns verified backup copies whose source file is no
// longer present in media.db (or unavailable while its library root is mounted)
// for a rule with MirrorDelete explicitly enabled.
// Notes: Offline/unmounted disks never produce deletion candidates.
func PreviewMirrorDelete(ctx context.Context, store *storage.Store, rule storage.BackupRule) ([]storage.BackupCopy, error) {
	if !rule.MirrorDelete {
		return nil, nil
	}
	libs, err := store.ListLibraries(ctx)
	if err != nil {
		return nil, err
	}
	mountedRoots := map[string]bool{}
	for _, l := range libs {
		if l.LibraryID != rule.LibraryID {
			continue
		}
		for _, r := range l.Roots {
			if st, serr := os.Stat(r); serr == nil && st.IsDir() {
				mountedRoots[filepath.Clean(r)] = true
			}
		}
	}
	if len(mountedRoots) == 0 {
		// Source library roots are offline; refuse to recommend any deletion.
		return nil, nil
	}
	copies, err := store.ListVerifiedBackupCopies(ctx, rule.RuleID)
	if err != nil {
		return nil, err
	}
	var candidates []storage.BackupCopy
	for _, c := range copies {
		mf, err := store.GetMediaFile(ctx, c.SrcFileID)
		if err != nil {
			// Source row was permanently removed after scan.
			candidates = append(candidates, c)
			continue
		}
		if !mf.Available && mountedRoots[filepath.Clean(mf.RootPath)] {
			candidates = append(candidates, c)
		}
	}
	return candidates, nil
}

// ApplyMirrorDelete moves user-confirmed backup copies into the target peer's
// recoverable .media-trash/ folder (never hard-deleting) when rule.MirrorDelete
// is enabled.
func ApplyMirrorDelete(ctx context.Context, store *storage.Store, localID peer.Identity, rule storage.BackupRule, copyIDs []string) (int, error) {
	if !rule.MirrorDelete {
		return 0, errors.New("backup: mirror delete is disabled for this rule")
	}
	if len(copyIDs) == 0 {
		return 0, nil
	}
	targetPeer, err := store.GetPairedPeer(ctx, rule.TargetNodeID)
	if err != nil {
		return 0, err
	}
	allowed := map[string]storage.BackupCopy{}
	cands, err := PreviewMirrorDelete(ctx, store, rule)
	if err != nil {
		return 0, err
	}
	for _, c := range cands {
		allowed[c.CopyID] = c
	}
	cli, addr, err := backupClient(localID, targetPeer, 30*time.Second)
	if err != nil {
		return 0, err
	}
	defer cli.CloseIdleConnections()
	trashed := 0
	for _, cid := range copyIDs {
		cp, ok := allowed[cid]
		if !ok || cp.RemoteFileID == "" {
			continue
		}
		payload, _ := json.Marshal(map[string]any{"copyId": cp.CopyID, "originFileId": cp.SrcFileID})
		delete(allowed, cid)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/peer/v1/backup/trash/"+string(cp.RemoteFileID), bytes.NewReader(payload))
		if err != nil {
			return trashed, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			return trashed, err
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusForbidden {
			return trashed, ErrBackupForbidden
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
			return trashed, fmt.Errorf("backup: remote trash HTTP %d", resp.StatusCode)
		}
		_ = store.DeleteBackupCopy(ctx, cp.CopyID)
		trashed++
	}
	return trashed, nil
}

// ArchiveFileToPeer uploads a single original media file to an authorized
// target peer over pinned mTLS 1.3 and verifies its SHA-256 commit before
// returning, supporting cross-node AV1 "Archive Original" (PLAN.md §10.2).
func ArchiveFileToPeer(ctx context.Context, store *storage.Store, localID peer.Identity, targetPeer storage.PairedPeer, mf identity.MediaFile, absPath string) (identity.FileID, string, error) {
	st, err := os.Stat(absPath)
	if err != nil {
		return "", "", err
	}
	hash, err := probe.HashFile(ctx, absPath)
	if err != nil {
		return "", "", err
	}
	wk, _ := store.GetWork(ctx, mf.MediaID)
	edLabel := "Original"
	cutKind := identity.CutStandard
	if eds, _ := store.ListEditions(ctx, mf.MediaID); len(eds) > 0 {
		for _, ed := range eds {
			if ed.EditionID == mf.EditionID {
				edLabel = ed.Label
				cutKind = ed.CutKind
				break
			}
		}
	}
	cli, addr, err := backupClient(localID, targetPeer, 5*time.Minute)
	if err != nil {
		return "", "", err
	}
	defer cli.CloseIdleConnections()
	tid := deterministicTransferID("archive:"+string(mf.FileID), hash)
	remoteFileID, _, err := uploadAndCommit(ctx, cli, addr, "", tid, absPath, 0, commitRequest{
		MediaID:      mf.MediaID,
		EditionID:    mf.EditionID,
		OriginFileID: mf.FileID,
		Namespace:    wk.Namespace,
		Code:         wk.Code,
		Title:        wk.Title,
		EditionLabel: edLabel,
		CutKind:      cutKind,
		DurationMs:   mf.DurationMs,
		VideoCodec:   mf.VideoCodec,
		AudioCodec:   mf.AudioCodec,
		Container:    mf.Container,
		Width:        mf.Width,
		Height:       mf.Height,
		FileName:     filepath.Base(mf.RelPath),
		ExpectedSize: st.Size(),
		ExpectedHash: hash,
	})
	if err != nil {
		return "", "", err
	}
	// Independently confirm the archived file's live SHA-256 on the target node
	// before allowing the caller to remove or replace the local original.
	vReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/peer/v1/backup/verify/"+string(remoteFileID), nil)
	if err != nil {
		return "", "", err
	}
	vResp, err := cli.Do(vReq)
	if err != nil {
		return "", "", err
	}
	defer vResp.Body.Close()
	if vResp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("backup: archive verify HTTP %d", vResp.StatusCode)
	}
	var vr struct {
		SHA256 string `json:"sha256"`
	}
	if err := json.NewDecoder(vResp.Body).Decode(&vr); err != nil || !strings.EqualFold(vr.SHA256, hash) {
		return "", "", errors.New("backup: archive remote SHA-256 verification mismatch")
	}
	return remoteFileID, hash, nil
}
