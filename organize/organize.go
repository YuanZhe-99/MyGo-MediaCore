// Package organize implements Media Core's safe path template renderer, Dry Run
// planner, journaled file mover (with cross-volume copy-verify-commit), and
// one-click batch Undo.
package organize

import (
	"context"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// DefaultTemplate is the default organization path template matching design/Organize.html.
const DefaultTemplate = "{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}"

// DefaultUnknownYearLabel is used for {Year} when a work has no release year
// and the library has not configured a custom UnknownYearLabel.
const DefaultUnknownYearLabel = "Unknown Year"

// Supported multi-part numbering formats for {Part} and collision disambiguation.
const (
	PartFormatCD   = "cd"   // cd1, cd2 (default)
	PartFormatNum  = "num"  // 1, 2
	PartFormatNum2 = "num2" // 01, 02
	PartFormatPart = "part" // part1, part2
)

// ReasonMissingCode identifies a skipped_conflict plan item skipped because the
// path template includes {Code} and the work currently has no catalog code.
const ReasonMissingCode = "missing_code"

// TemplateFields supplies metadata values interpolated into a path template.
type TemplateFields struct {
	Year             string
	UnknownYearLabel string
	Studio           string
	Series           string
	Performer        string
	Namespace        string
	Code             string
	Title            string
	Edition          string
	Resolution       string
	Subtitle         string
	Part             string
	Ext              string
}

// NormalizePartFormat maps empty or unrecognized part-format tokens to PartFormatCD.
func NormalizePartFormat(raw string) string {
	if norm := storage.NormalizePartFormat(raw); norm != "" {
		return norm
	}
	return PartFormatCD
}

// FormatPart formats a positive multi-part index using the chosen format style
// (cd -> "cd1", num -> "1", num2 -> "01", part -> "part1"), or "" when part <= 0.
func FormatPart(part int, format string) string {
	if part <= 0 {
		return ""
	}
	switch NormalizePartFormat(format) {
	case PartFormatNum:
		return fmt.Sprintf("%d", part)
	case PartFormatNum2:
		return fmt.Sprintf("%02d", part)
	case PartFormatPart:
		return fmt.Sprintf("part%d", part)
	default:
		return identity.FormatPartTag(part)
	}
}

// EffectiveUnknownYearLabel returns the sanitized folder name used when {Year}
// is missing, falling back to DefaultUnknownYearLabel if raw is empty or unsafe.
func EffectiveUnknownYearLabel(raw string) string {
	clean := sanitizeSegment(strings.TrimSpace(raw), 32)
	if clean == "" || clean == "." || clean == ".." {
		return DefaultUnknownYearLabel
	}
	return clean
}

// NormalizeStoredUnknownYearLabel returns "" when raw resolves to the default
// label (keeping storage and peer sync payloads minimal), or the sanitized label.
func NormalizeStoredUnknownYearLabel(raw string) string {
	eff := EffectiveUnknownYearLabel(raw)
	if eff == DefaultUnknownYearLabel {
		return ""
	}
	return eff
}

// NormalizeMissingCodeFolder sanitizes a per-library relative folder pattern
// used to route works without a catalog code when the library template contains
// {Code} (for example "0000/Unknown" or "{Year}/Unknown"). Dot-prefixed and
// traversal segments are dropped; returns "" when blank or unsafe (keeping the
// default behavior of skipping uncoded files in place).
func NormalizeMissingCodeFolder(raw string) string {
	slash := strings.ReplaceAll(strings.TrimSpace(raw), `\`, "/")
	if slash == "" {
		return ""
	}
	var out []string
	for _, seg := range strings.Split(slash, "/") {
		seg = strings.TrimSpace(seg)
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, ".") {
			continue
		}
		if seg == "{Year}" {
			out = append(out, "{Year}")
		} else {
			clean := strings.TrimSpace(strings.TrimLeft(sanitizeSegment(seg, 64), "."))
			if clean == "" || clean == "." || clean == ".." {
				continue
			}
			out = append(out, clean)
		}
		if len(out) >= 6 {
			break
		}
	}
	return strings.Join(out, "/")
}

// RenderMissingCodeFolder expands folderPattern (normalized via
// NormalizeMissingCodeFolder) for an uncoded work, replacing {Year} with the
// 4-digit release year or EffectiveUnknownYearLabel(unknownYearLabel).
func RenderMissingCodeFolder(folderPattern, releaseDate, unknownYearLabel string) string {
	normPat := NormalizeMissingCodeFolder(folderPattern)
	if normPat == "" {
		return ""
	}
	year := strings.TrimSpace(releaseDate)
	if len(year) >= 4 {
		year = year[:4]
	}
	if year == "" {
		year = EffectiveUnknownYearLabel(unknownYearLabel)
	}
	var out []string
	for _, seg := range strings.Split(normPat, "/") {
		if strings.Contains(seg, "{Year}") {
			seg = strings.ReplaceAll(seg, "{Year}", year)
		}
		clean := strings.TrimSpace(strings.TrimLeft(sanitizeSegment(seg, 64), "."))
		if clean == "" || clean == "." || clean == ".." {
			continue
		}
		out = append(out, clean)
	}
	return strings.Join(out, "/")
}

// PlanItem describes one proposed file move or conflict skip in a Dry Run.
type PlanItem struct {
	OpID        string                  `json:"opId"`
	FileID      identity.FileID         `json:"fileId"`
	MediaID     identity.MediaID        `json:"mediaId"`
	Code        string                  `json:"code"`
	SrcRoot     string                  `json:"srcRoot"`
	SrcRel      string                  `json:"srcRel"`
	DstRoot     string                  `json:"dstRoot"`
	DstRel      string                  `json:"dstRel"`
	CrossVolume bool                    `json:"crossVolume"`
	Companions  []storage.CompanionMove `json:"companions"`
	ContentHash string                  `json:"contentHash"`
	Status      string                  `json:"status"` // "ready", "noop", "skipped_conflict"
	Reason      string                  `json:"reason"`
}

// ApplyProgress reports incremental progress while ApplyPlanWithProgress
// executes a previewed organize plan.
type ApplyProgress struct {
	Done        int    `json:"done"`
	Total       int    `json:"total"`
	Moved       int    `json:"moved"`
	Conflicts   int    `json:"conflicts"`
	Failed      int    `json:"failed"`
	Skipped     int    `json:"skipped"`
	Percent     int    `json:"percent"`
	CurrentName string `json:"currentName,omitempty"`
}

// Plan is the read-only Dry Run preview of organizing a library.
type Plan struct {
	LibraryID     identity.LibraryID `json:"libraryId"`
	LibraryName   string             `json:"libraryName"`
	Template      string             `json:"template"`
	Items         []PlanItem         `json:"items"`
	ReadyCount    int                `json:"readyCount"`
	CrossVolCount int                `json:"crossVolCount"`
	ConflictCount int                `json:"conflictCount"`
	NoopCount     int                `json:"noopCount"`
}

var (
	reMultiSpace    = regexp.MustCompile(`\s+`)
	reSiblingLetter = regexp.MustCompile(`(?i)[-_ .]([A-Z])$`)
	winReservedName = map[string]bool{
		"CON": true, "PRN": true, "AUX": true, "NUL": true,
		"COM1": true, "COM2": true, "COM3": true, "COM4": true, "COM5": true, "COM6": true, "COM7": true, "COM8": true, "COM9": true,
		"LPT1": true, "LPT2": true, "LPT3": true, "LPT4": true, "LPT5": true, "LPT6": true, "LPT7": true, "LPT8": true, "LPT9": true,
	}
)

// RenderTemplate renders tpl using f, sanitizing every path segment for
// cross-platform safety (Windows + macOS + Linux) and rejecting path traversal.
// Inputs: template string tpl and TemplateFields f.
// Returns: normalized forward-slash relative path inside the library root.
func RenderTemplate(tpl string, f TemplateFields) (string, error) {
	return renderTemplate(tpl, f, true)
}

func renderTemplate(tpl string, f TemplateFields, sanitize bool) (string, error) {
	tpl = strings.TrimSpace(tpl)
	if tpl == "" {
		tpl = DefaultTemplate
	}
	year := strings.TrimSpace(f.Year)
	if len(year) >= 4 {
		year = year[:4]
	}
	if year == "" {
		year = EffectiveUnknownYearLabel(f.UnknownYearLabel)
	}
	studio := fallback(f.Studio, "Unknown Studio")
	series := fallback(f.Series, "Standalone")
	performer := fallback(f.Performer, "Unknown Performer")
	ns := fallback(f.Namespace, "local")
	code := strings.TrimSpace(f.Code)
	if code == "" {
		code = fallback(f.Title, "Untitled")
	}
	title := fallback(f.Title, code)
	edition := strings.TrimSpace(f.Edition)
	if isGenericEditionLabel(edition) {
		edition = ""
	}
	res := strings.TrimSpace(f.Resolution)
	sub := strings.TrimSpace(f.Subtitle)
	part := strings.TrimSpace(f.Part)
	ext := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(f.Ext)), ".")
	if ext == "" {
		ext = "mp4"
	}

	cleanSeg := func(s string, maxRunes int) string {
		if sanitize {
			return sanitizeSegment(s, maxRunes)
		}
		return sanitizeMinimal(s)
	}

	hasSubTok := strings.Contains(tpl, "{Subtitle}")
	hasPartTok := strings.Contains(tpl, "{Part}")
	cleanSub := cleanSeg(sub, 16)
	cleanPart := cleanSeg(part, 16)
	emptyOptional := map[string]bool{
		"{Edition}":    edition == "",
		"{Resolution}": res == "",
		"{Subtitle}":   cleanSub == "",
		"{Part}":       cleanPart == "",
	}

	repl := strings.NewReplacer(
		"{Year}", cleanSeg(year, 32),
		"{Studio}", cleanSeg(studio, 64),
		"{Series}", cleanSeg(series, 64),
		"{Performer}", cleanSeg(performer, 64),
		"{Namespace}", cleanSeg(ns, 24),
		"{Code}", cleanSeg(code, 48),
		"{Title}", cleanSeg(title, 80),
		"{Edition}", cleanSeg(edition, 32),
		"{Resolution}", cleanSeg(res, 16),
		"{Subtitle}", cleanSub,
		"{Part}", cleanPart,
		"{Ext}", sanitizeSegment(ext, 12),
	)

	tplSlash := strings.ReplaceAll(tpl, `\`, "/")
	tplParts := strings.Split(tplSlash, "/")
	var cleanParts []string
	for i, rawSeg := range tplParts {
		isFile := i == len(tplParts)-1
		rawSeg = stripEmptyOptionalTokens(rawSeg, emptyOptional, isFile)
		injectedSub := false
		if isFile && cleanSub != "" && !hasSubTok && cleanPart != "" && strings.Contains(rawSeg, "{Part}") {
			if inserted, ok := insertTagBeforePartToken(rawSeg, cleanSub); ok {
				rawSeg = inserted
				injectedSub = true
			}
		}
		seg := strings.TrimSpace(repl.Replace(rawSeg))
		if seg == "" || seg == "." || seg == ".." {
			continue
		}
		if isFile {
			// Preserve Chinese-subtitle marker (e.g. -C) and multi-part suffix before
			// extension when the template does not place them explicitly.
			if cleanSub != "" && !hasSubTok && !injectedSub {
				e := filepath.Ext(seg)
				base := strings.TrimSuffix(seg, e)
				seg = base + "-" + cleanSub + e
			}
			if cleanPart != "" && !hasPartTok {
				e := filepath.Ext(seg)
				base := strings.TrimSuffix(seg, e)
				seg = base + "-" + cleanPart + e
			}
			if sanitize {
				seg = sanitizeFilename(seg, 140)
			} else {
				seg = sanitizeMinimal(seg)
				if seg == "" {
					seg = "file." + ext
				}
			}
		} else {
			seg = cleanSeg(seg, 96)
		}
		if seg == "" || seg == "." || seg == ".." {
			continue
		}
		cleanParts = append(cleanParts, seg)
	}
	if len(cleanParts) == 0 {
		return "", errors.New("organize: template produced empty path")
	}
	return strings.Join(cleanParts, "/"), nil
}

var optionalTemplateTokens = []string{"{Edition}", "{Resolution}", "{Subtitle}", "{Part}"}

// stripEmptyOptionalTokens removes each empty optional placeholder along with
// any immediately enclosing empty bracket pair and one adjacent separator run
// (-, _, ., spaces) so omitted tags leave no dangling punctuation.
func stripEmptyOptionalTokens(seg string, empty map[string]bool, isFile bool) string {
	for _, tok := range optionalTemplateTokens {
		if !empty[tok] {
			continue
		}
		for {
			idx := strings.Index(seg, tok)
			if idx < 0 {
				break
			}
			start, end := idx, idx+len(tok)
			// Expand across an enclosing pair such as ({Part}), [{Subtitle}], （{Edition}）, 【{Part}】.
			for {
				ls := strings.TrimRight(seg[:start], " \t")
				rs := strings.TrimLeft(seg[end:], " \t")
				if ls == "" || rs == "" {
					break
				}
				openR, openSz := utf8.DecodeLastRuneInString(ls)
				closeR, closeSz := utf8.DecodeRuneInString(rs)
				if !matchingWrapperPair(openR, closeR) {
					break
				}
				start = len(ls) - openSz
				end = len(seg) - len(rs) + closeSz
			}
			leftTrim := trimRightSepIndex(seg, start)
			afterOpener := false
			if start > 0 {
				prevR, _ := utf8.DecodeLastRuneInString(seg[:start])
				afterOpener = isWrapperOpener(prevR)
			}
			if leftTrim < start && leftTrim > 0 {
				start = leftTrim
			} else if leftTrim == 0 || afterOpener {
				start = leftTrim
				end = trimLeftSepIndex(seg, end, isFile)
			}
			seg = seg[:start] + seg[end:]
		}
	}
	return seg
}

func matchingWrapperPair(open, close rune) bool {
	return (open == '(' && close == ')') ||
		(open == '[' && close == ']') ||
		(open == '（' && close == '）') ||
		(open == '【' && close == '】')
}

func isWrapperOpener(r rune) bool {
	return r == '(' || r == '[' || r == '（' || r == '【'
}

func isTemplateSepByte(b byte) bool {
	return b == '-' || b == '_' || b == '.' || b == ' ' || b == '\t'
}

func trimRightSepIndex(seg string, pos int) int {
	for pos > 0 && isTemplateSepByte(seg[pos-1]) {
		pos--
	}
	return pos
}

func trimLeftSepIndex(seg string, pos int, isFile bool) int {
	for pos < len(seg) {
		b := seg[pos]
		if b == '-' || b == '_' || b == ' ' || b == '\t' {
			pos++
			continue
		}
		if b == '.' {
			// Keep the dot that introduces the file extension (e.g. ".{Ext}" or ".mkv").
			rest := seg[pos+1:]
			if isFile && (rest == "{Ext}" || (strings.IndexByte(rest, '.') < 0 && !strings.ContainsAny(rest, "-_ \t{}"))) {
				break
			}
			pos++
			continue
		}
		break
	}
	return pos
}

// insertTagBeforePartToken inserts "-<tag>" immediately before the separator or
// wrapper preceding {Part} inside a filename template segment when non-leading.
func insertTagBeforePartToken(rawSeg, tag string) (string, bool) {
	pIdx := strings.Index(rawSeg, "{Part}")
	if pIdx <= 0 {
		return rawSeg, false
	}
	ins := pIdx
	for ins > 0 {
		r, sz := utf8.DecodeLastRuneInString(rawSeg[:ins])
		if r == '-' || r == '_' || r == '.' || r == ' ' || r == '\t' || isWrapperOpener(r) {
			ins -= sz
			continue
		}
		break
	}
	if ins <= 0 || ins == pIdx {
		return rawSeg, false
	}
	return rawSeg[:ins] + "-" + tag + rawSeg[ins:], true
}

// ValidateTemplate trims and validates an organize path template against
// synthetic sample fields without modifying storage.
// Inputs: raw template string.
// Returns: trimmed template string or a validation error.
func ValidateTemplate(template string) (string, error) {
	tpl := strings.TrimSpace(template)
	if tpl == "" {
		return "", errors.New("organize: template cannot be empty")
	}
	if _, err := RenderTemplate(tpl, TemplateFields{
		Year:       "2026",
		Studio:     "Studio",
		Series:     "Series",
		Performer:  "Performer",
		Namespace:  identity.NamespaceStandard,
		Code:       "SAMPLE-001",
		Title:      "Title",
		Edition:    "Edition",
		Resolution: "1080p",
		Subtitle:   "C",
		Part:       "cd1",
		Ext:        "mp4",
	}); err != nil {
		return "", err
	}
	return tpl, nil
}

// SaveTemplate validates a path template against synthetic fields, bumps the
// library's organize_template_rev, and persists it in media.db.
func SaveTemplate(ctx context.Context, store *storage.Store, libraryID identity.LibraryID, template string) (storage.Library, error) {
	tpl, err := ValidateTemplate(template)
	if err != nil {
		return storage.Library{}, err
	}
	lib, err := store.GetLibrary(ctx, libraryID)
	if err != nil {
		return storage.Library{}, err
	}
	newRev, err := store.NextLamport(ctx, lib.OrganizeTemplateRev)
	if err != nil {
		return storage.Library{}, err
	}
	lib.PathTemplate = tpl
	lib.OrganizeTemplateRev = newRev
	lib.OrganizeTemplateNode = store.LocalNode()
	return store.UpdateLibrarySettings(ctx, lib)
}

type planCandidate struct {
	mf         storage.SyncMediaFile
	code       string
	srcRoot    string
	srcRel     string
	srcAbs     string
	dstRoot    string
	dstRel     string
	dstAbs     string
	dstKey     string
	crossVol   bool
	editionTag string
	subTag     string
	resolution string
	videoCodec string
	siblingLtr string
	isNoop     bool
}

func (c *planCandidate) setDstRel(dstRel string) {
	c.dstRel = dstRel
	c.dstAbs = filepath.Clean(filepath.Join(c.dstRoot, filepath.FromSlash(dstRel)))
	c.dstKey = strings.ToLower(c.dstAbs)
}

// PlanLibrary computes a non-destructive Dry Run plan for lib without modifying
// any files on disk or in the database.
// Inputs: ctx, store, lib, and optional templateOverride (uses lib.PathTemplate when empty).
// Returns: Plan with ready, cross-volume, no-op, and conflict counts.
// Notes: files are sorted deterministically by (sync_file_id, rel_path, file_id)
// so independent peers compute identical destinations. Distinct moving files
// sharing a MediaID that collide on dstRel are disambiguated deterministically
// (sibling -A/-B set, then edition/resolution/codec tags, then -cd1/-cd2), while
// unrelated or pre-existing unknown files on disk are always skipped_conflict.
func PlanLibrary(ctx context.Context, store *storage.Store, lib storage.Library, templateOverride string) (Plan, error) {
	tpl := strings.TrimSpace(templateOverride)
	if tpl == "" {
		tpl = strings.TrimSpace(lib.PathTemplate)
	}
	if tpl == "" {
		tpl = DefaultTemplate
	}
	plan := Plan{
		LibraryID:   lib.LibraryID,
		LibraryName: lib.Name,
		Template:    tpl,
	}
	if len(lib.Roots) == 0 {
		return plan, nil
	}
	if err := ctx.Err(); err != nil {
		return plan, err
	}

	syncFiles, err := store.ListLibrarySyncFiles(ctx, lib.LibraryID)
	if err != nil {
		return plan, err
	}

	cleanRoots := make([]string, 0, len(lib.Roots))
	for _, r := range lib.Roots {
		if strings.TrimSpace(r) != "" {
			cleanRoots = append(cleanRoots, filepath.Clean(r))
		}
	}
	if len(cleanRoots) == 0 {
		return plan, nil
	}
	fallbackRoot := pickHealthyRoot(cleanRoots)

	// Load active recovery-area entries so files inside internal managed folders
	// (such as .media-recovery) or already moved to recovery are never organized.
	recMatcher := loadActiveRecoveryMatcher(ctx, store, lib.LibraryID)

	// Filter to available files belonging to one of lib's configured roots and
	// sort deterministically before planning.
	var available []storage.SyncMediaFile
	for _, mf := range syncFiles {
		if !mf.Available {
			continue
		}
		if !matchesAnyRoot(mf.RootPath, cleanRoots) {
			continue
		}
		if isInternalPath(mf.RootPath) || isInternalPath(mf.RelPath) {
			continue
		}
		srcAbs := filepath.Clean(filepath.Join(filepath.Clean(mf.RootPath), filepath.FromSlash(mf.RelPath)))
		if recMatcher.isRecoveryPath(srcAbs) {
			continue
		}
		if recMatcher.isRecoveredOrig(srcAbs, mf.SyncFileID) && fileAbsent(srcAbs) {
			continue
		}
		available = append(available, mf)
	}
	sort.Slice(available, func(i, j int) bool {
		ai, aj := available[i], available[j]
		if ai.SyncFileID != "" && aj.SyncFileID != "" && ai.SyncFileID != aj.SyncFileID {
			return ai.SyncFileID < aj.SyncFileID
		}
		if (ai.SyncFileID != "") != (aj.SyncFileID != "") {
			return ai.SyncFileID != ""
		}
		ri := filepath.ToSlash(filepath.Clean(ai.RelPath))
		rj := filepath.ToSlash(filepath.Clean(aj.RelPath))
		if ri != rj {
			return ri < rj
		}
		if ai.RootPath != aj.RootPath {
			return ai.RootPath < aj.RootPath
		}
		return ai.FileID < aj.FileID
	})

	// Step 1: build base rendered destinations for every candidate.
	candidates := make([]*planCandidate, 0, len(available))
	for _, mf := range available {
		if err := ctx.Err(); err != nil {
			return plan, err
		}
		w, err := store.GetWork(ctx, mf.MediaID)
		if err != nil {
			continue
		}
		rel, _ := store.GetWorkRelations(ctx, mf.MediaID)
		eds, _ := store.ListEditions(ctx, mf.MediaID)
		rawEdLabel := ""
		for _, ed := range eds {
			if ed.EditionID == mf.EditionID && !strings.EqualFold(ed.Label, "Original") {
				rawEdLabel = ed.Label
				break
			}
		}
		edTag := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rawEdLabel), " (Multi-part)"))
		if isGenericEditionLabel(edTag) {
			edTag = ""
		}
		firstPerf := ""
		if len(rel.Performers) > 0 {
			firstPerf = rel.Performers[0].Name
		}

		srcRelNorm := filepath.ToSlash(filepath.Clean(mf.RelPath))
		srcStem := strings.TrimSuffix(filepath.Base(srcRelNorm), filepath.Ext(srcRelNorm))
		partNum := detectPartNumber(srcRelNorm, mf.PartNumber)
		part := FormatPart(partNum, lib.PartFormat)
		subTag := detectSubtitleTag(srcRelNorm, rawEdLabel)
		res := resolutionLabel(mf.Height)
		ext := strings.TrimPrefix(filepath.Ext(srcRelNorm), ".")

		codeField := strings.TrimSpace(w.Code)
		if strings.Contains(tpl, "{Code}") && codeField == "" {
			cleanRoot := filepath.Clean(mf.RootPath)
			if folder := RenderMissingCodeFolder(lib.MissingCodeFolder, w.ReleaseDate, lib.UnknownYearLabel); folder != "" {
				baseName := path.Base(srcRelNorm)
				if baseName != "" && baseName != "." && baseName != "/" {
					dstRoot := cleanRoot
					if dstRoot == "" {
						dstRoot = fallbackRoot
					}
					srcAbs := filepath.Clean(filepath.Join(cleanRoot, filepath.FromSlash(srcRelNorm)))
					c := &planCandidate{
						mf:         mf,
						code:       "",
						srcRoot:    cleanRoot,
						srcRel:     srcRelNorm,
						srcAbs:     srcAbs,
						dstRoot:    dstRoot,
						crossVol:   !sameVolume(cleanRoot, dstRoot),
						editionTag: edTag,
						subTag:     subTag,
						resolution: res,
						videoCodec: strings.ToLower(strings.TrimSpace(mf.VideoCodec)),
						siblingLtr: extractSiblingLetter(srcStem),
					}
					c.setDstRel(folder + "/" + baseName)
					c.isNoop = c.srcAbs == c.dstAbs
					candidates = append(candidates, c)
					continue
				}
			}
			plan.ConflictCount++
			plan.Items = append(plan.Items, PlanItem{
				OpID:        string(identity.NewFileID()),
				FileID:      mf.FileID,
				MediaID:     mf.MediaID,
				SrcRoot:     cleanRoot,
				SrcRel:      srcRelNorm,
				DstRoot:     cleanRoot,
				DstRel:      srcRelNorm,
				ContentHash: mf.ContentHash,
				Status:      "skipped_conflict",
				Reason:      ReasonMissingCode,
			})
			continue
		}
		titleField := strings.TrimSpace(w.Title)
		if codeField == "" {
			codeField = fallback(titleField, srcStem)
		}
		if titleField == "" {
			titleField = codeField
		}

		dstRel, err := renderTemplate(tpl, TemplateFields{
			Year:             w.ReleaseDate,
			UnknownYearLabel: lib.UnknownYearLabel,
			Studio:           rel.StudioName,
			Series:           rel.SeriesName,
			Performer:        firstPerf,
			Namespace:        w.Namespace,
			Code:             codeField,
			Title:            titleField,
			Edition:          edTag,
			Resolution:       res,
			Subtitle:         subTag,
			Part:             part,
			Ext:              ext,
		}, lib.SanitizeFilenames)
		if err != nil {
			continue
		}

		cleanRoot := filepath.Clean(mf.RootPath)
		dstRoot := cleanRoot
		if dstRoot == "" {
			dstRoot = fallbackRoot
		}
		srcAbs := filepath.Clean(filepath.Join(cleanRoot, filepath.FromSlash(srcRelNorm)))
		c := &planCandidate{
			mf:         mf,
			code:       w.Code,
			srcRoot:    cleanRoot,
			srcRel:     srcRelNorm,
			srcAbs:     srcAbs,
			dstRoot:    dstRoot,
			crossVol:   !sameVolume(cleanRoot, dstRoot),
			editionTag: edTag,
			subTag:     subTag,
			resolution: res,
			videoCodec: strings.ToLower(strings.TrimSpace(mf.VideoCodec)),
			siblingLtr: extractSiblingLetter(srcStem),
		}
		c.setDstRel(dstRel)
		c.isNoop = c.srcAbs == c.dstAbs
		candidates = append(candidates, c)
	}

	// Step 2: reserve exact-match noop destinations so movers cannot claim them.
	claimedDst := map[string]bool{}
	noopByDst := map[string]*planCandidate{}
	moverGroups := map[string][]*planCandidate{}
	var groupOrder []string
	for _, c := range candidates {
		if c.isNoop {
			claimedDst[c.dstKey] = true
			if _, exists := noopByDst[c.dstKey]; !exists {
				noopByDst[c.dstKey] = c
			}
			continue
		}
		if _, exists := moverGroups[c.dstKey]; !exists {
			groupOrder = append(groupOrder, c.dstKey)
		}
		moverGroups[c.dstKey] = append(moverGroups[c.dstKey], c)
	}

	// Step 3: deterministically disambiguate same-MediaID collisions.
	for _, dstKey := range groupOrder {
		grp := moverGroups[dstKey]
		noopHolder := noopByDst[dstKey]

		// Partition by MediaID while preserving deterministic order.
		byMedia := map[identity.MediaID][]*planCandidate{}
		var mediaOrder []identity.MediaID
		for _, c := range grp {
			if _, ok := byMedia[c.mf.MediaID]; !ok {
				mediaOrder = append(mediaOrder, c.mf.MediaID)
			}
			byMedia[c.mf.MediaID] = append(byMedia[c.mf.MediaID], c)
		}

		for _, mid := range mediaOrder {
			sub := byMedia[mid]
			if len(sub) == 1 {
				// Single mover targeting a path already occupied by a noop file of the
				// same MediaID: disambiguate only if it carries an explicit, distinct
				// non-generic tag (edition/resolution/codec); otherwise keep the base
				// path so it is reported as skipped_conflict (never silently renamed).
				if noopHolder != nil && noopHolder.mf.MediaID == mid {
					if tag := distinctTagAgainst(sub[0], noopHolder); tag != "" {
						sub[0].setDstRel(appendFilenameSuffix(sub[0].dstRel, tag, lib.SanitizeFilenames))
					}
				}
				continue
			}
			disambiguateSameMediaGroup(sub, lib.SanitizeFilenames, lib.PartFormat)
		}
	}

	// Step 4: emit PlanItems with strict conflict checks and per-part sidecars.
	claimedCompSrc := map[string]bool{}
	dirCache := map[string][]os.DirEntry{}
	for _, c := range candidates {
		item := PlanItem{
			OpID:        string(identity.NewFileID()),
			FileID:      c.mf.FileID,
			MediaID:     c.mf.MediaID,
			Code:        c.code,
			SrcRoot:     c.srcRoot,
			SrcRel:      c.srcRel,
			DstRoot:     c.dstRoot,
			DstRel:      c.dstRel,
			CrossVolume: c.crossVol,
			ContentHash: c.mf.ContentHash,
		}

		if c.srcAbs == c.dstAbs {
			item.Status = "noop"
			plan.NoopCount++
			plan.Items = append(plan.Items, item)
			claimedDst[c.dstKey] = true
			continue
		}

		// Conflict check 1: another planned op already targets dstAbs.
		if claimedDst[c.dstKey] {
			item.Status = "skipped_conflict"
			item.Reason = fmt.Sprintf("%s already targeted by another file in this batch (add {Edition} or review)", filepath.Base(c.dstRel))
			plan.ConflictCount++
			plan.Items = append(plan.Items, item)
			continue
		}

		// Conflict check 2: a file already exists at dstAbs on disk (never overwrite),
		// allowing strictly same-file case-only renames (e.g. media-104.mkv -> MEDIA-104.mkv).
		if _, statErr := os.Lstat(c.dstAbs); statErr == nil {
			if !(isCaseOnlyRename(c.srcAbs, c.dstAbs) && sameFileOnDisk(c.srcAbs, c.dstAbs)) {
				item.Status = "skipped_conflict"
				item.Reason = fmt.Sprintf("%s already exists at destination (never overwritten by default)", filepath.Base(c.dstRel))
				plan.ConflictCount++
				plan.Items = append(plan.Items, item)
				continue
			}
		}

		if lib.MoveSidecars {
			item.Companions = FindCompanionMoves(c.srcRoot, c.srcRel, c.dstRel, false, claimedCompSrc, dirCache)
		}
		item.Status = "ready"
		claimedDst[c.dstKey] = true
		plan.ReadyCount++
		if c.crossVol {
			plan.CrossVolCount++
		}
		plan.Items = append(plan.Items, item)
	}
	return plan, nil
}

func disambiguateSameMediaGroup(group []*planCandidate, sanitize bool, partFormat string) {
	if len(group) < 2 {
		return
	}
	// (a) Contiguous distinct sibling letter suffixes (e.g. -A/-B, -A/-B/-C).
	if letters, ok := contiguousSiblingLetters(group); ok {
		for i, c := range group {
			c.setDstRel(appendFilenameSuffix(c.dstRel, letters[i], sanitize))
		}
		return
	}
	// (b) Minimal combination of distinct Edition / Subtitle / Resolution / VideoCodec tags.
	if tags, ok := distinctAttributeTags(group); ok {
		for i, c := range group {
			if tags[i] != "" {
				c.setDstRel(appendFilenameSuffix(c.dstRel, tags[i], sanitize))
			}
		}
		return
	}
	// (c) Deterministic part tags (using the library's PartFormat) following the
	// pre-sorted (sync_file_id, rel_path, file_id) order.
	for i, c := range group {
		c.setDstRel(appendFilenameSuffix(c.dstRel, FormatPart(i+1, partFormat), sanitize))
	}
}

func contiguousSiblingLetters(group []*planCandidate) ([]string, bool) {
	letters := make([]string, len(group))
	seen := make(map[byte]bool, len(group))
	var minCh, maxCh byte = 'Z', 'A'
	for i, c := range group {
		if len(c.siblingLtr) != 1 {
			return nil, false
		}
		ch := c.siblingLtr[0]
		if ch < 'A' || ch > 'Z' || seen[ch] {
			return nil, false
		}
		seen[ch] = true
		if ch < minCh {
			minCh = ch
		}
		if ch > maxCh {
			maxCh = ch
		}
		letters[i] = c.siblingLtr
	}
	if int(maxCh-minCh)+1 != len(group) {
		return nil, false
	}
	return letters, true
}

func distinctAttributeTags(group []*planCandidate) ([]string, bool) {
	edDiff := hasDifferingValues(group, func(c *planCandidate) string { return strings.ToLower(c.editionTag) })
	subDiff := hasDifferingValues(group, func(c *planCandidate) string { return strings.ToLower(c.subTag) })
	resDiff := hasDifferingValues(group, func(c *planCandidate) string { return strings.ToLower(c.resolution) })
	codecDiff := hasDifferingValues(group, func(c *planCandidate) string { return strings.ToLower(c.videoCodec) })
	if !edDiff && !subDiff && !resDiff && !codecDiff {
		return nil, false
	}

	tags := make([]string, len(group))
	seen := make(map[string]bool, len(group))
	for i, c := range group {
		var parts []string
		if edDiff && c.editionTag != "" {
			parts = append(parts, c.editionTag)
		}
		if subDiff && c.subTag != "" {
			parts = append(parts, c.subTag)
		}
		if resDiff && c.resolution != "" {
			parts = append(parts, c.resolution)
		}
		if codecDiff && c.videoCodec != "" {
			parts = append(parts, c.videoCodec)
		}
		tag := strings.Join(parts, "-")
		key := strings.ToLower(tag)
		if seen[key] {
			return nil, false
		}
		seen[key] = true
		tags[i] = tag
	}
	return tags, true
}

func distinctTagAgainst(mover, holder *planCandidate) string {
	var parts []string
	if mover.editionTag != "" && !strings.EqualFold(mover.editionTag, holder.editionTag) {
		parts = append(parts, mover.editionTag)
	}
	if mover.subTag != "" && !strings.EqualFold(mover.subTag, holder.subTag) {
		parts = append(parts, mover.subTag)
	}
	if mover.resolution != "" && !strings.EqualFold(mover.resolution, holder.resolution) {
		parts = append(parts, mover.resolution)
	}
	if mover.videoCodec != "" && !strings.EqualFold(mover.videoCodec, holder.videoCodec) {
		parts = append(parts, mover.videoCodec)
	}
	return strings.Join(parts, "-")
}

func hasDifferingValues(group []*planCandidate, get func(*planCandidate) string) bool {
	if len(group) < 2 {
		return false
	}
	first := get(group[0])
	for _, c := range group[1:] {
		if get(c) != first {
			return true
		}
	}
	return false
}

func appendFilenameSuffix(dstRel, suffix string, sanitize bool) string {
	if strings.TrimSpace(suffix) == "" {
		return dstRel
	}
	cleanSuffix := sanitizeMinimal(suffix)
	if sanitize {
		cleanSuffix = sanitizeSegment(suffix, 32)
	}
	if cleanSuffix == "" {
		return dstRel
	}
	dir := path.Dir(dstRel)
	base := path.Base(dstRel)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	newBase := stem + "-" + cleanSuffix + ext
	if sanitize {
		newBase = sanitizeFilename(newBase, 140)
	}
	if dir == "." || dir == "" {
		return newBase
	}
	return dir + "/" + newBase
}

func extractSiblingLetter(stem string) string {
	m := reSiblingLetter.FindStringSubmatch(stem)
	if len(m) != 2 {
		return ""
	}
	return strings.ToUpper(m[1])
}

func isGenericEditionLabel(label string) bool {
	low := strings.ToLower(strings.TrimSpace(label))
	if low == "" || low == "original" || low == "standard" || low == "default" {
		return true
	}
	if strings.HasPrefix(low, "multi-part") || strings.Contains(low, "unknown duration") {
		return true
	}
	return false
}

func pickHealthyRoot(roots []string) string {
	for _, r := range roots {
		if safefs.CheckRootHealth(r, "", 0).Healthy {
			return r
		}
	}
	return roots[0]
}

func matchesAnyRoot(rootPath string, cleanRoots []string) bool {
	if strings.TrimSpace(rootPath) == "" {
		return false
	}
	cand := norm.NFC.String(filepath.ToSlash(filepath.Clean(rootPath)))
	for _, r := range cleanRoots {
		rn := norm.NFC.String(filepath.ToSlash(r))
		if cand == rn || safefs.SamePath(rootPath, r) {
			return true
		}
	}
	return false
}

func isInternalPath(p string) bool {
	if strings.TrimSpace(p) == "" {
		return false
	}
	slash := strings.ReplaceAll(p, `\`, "/")
	for _, seg := range strings.Split(slash, "/") {
		switch strings.ToLower(strings.TrimSpace(seg)) {
		case domain.Hidden("recovery"), domain.Hidden("trash"), domain.Hidden("archive"), domain.Hidden("staging"):
			return true
		}
	}
	return false
}

func normAbsKey(p string) string {
	if strings.TrimSpace(p) == "" {
		return ""
	}
	return strings.ToLower(norm.NFC.String(filepath.ToSlash(filepath.Clean(p))))
}

func fileAbsent(absPath string) bool {
	_, err := os.Lstat(absPath)
	return errors.Is(err, os.ErrNotExist)
}

type recoveryMatcher struct {
	recoveryPaths map[string]bool
	origPaths     map[string]bool
	syncFileIDs   map[string]bool
}

func loadActiveRecoveryMatcher(ctx context.Context, store *storage.Store, libID identity.LibraryID) recoveryMatcher {
	m := recoveryMatcher{}
	if store == nil {
		return m
	}
	if recs, err := store.ListSyncRecoveries(ctx, libID, "active", 500); err == nil {
		for _, r := range recs {
			if k := normAbsKey(r.RecoveryPath); k != "" {
				if m.recoveryPaths == nil {
					m.recoveryPaths = map[string]bool{}
				}
				m.recoveryPaths[k] = true
			}
			if r.OrigRootPath != "" && r.OrigRelPath != "" {
				if k := normAbsKey(filepath.Join(filepath.Clean(r.OrigRootPath), filepath.FromSlash(r.OrigRelPath))); k != "" {
					if m.origPaths == nil {
						m.origPaths = map[string]bool{}
					}
					m.origPaths[k] = true
				}
			}
			if r.SyncFileID != "" {
				if m.syncFileIDs == nil {
					m.syncFileIDs = map[string]bool{}
				}
				m.syncFileIDs[r.SyncFileID] = true
			}
		}
	}
	if orecs, err := store.ListActiveOptimizerRecoveriesByLibrary(ctx, libID); err == nil {
		for _, r := range orecs {
			if k := normAbsKey(r.RecoveryPath); k != "" {
				if m.recoveryPaths == nil {
					m.recoveryPaths = map[string]bool{}
				}
				m.recoveryPaths[k] = true
			}
		}
	}
	return m
}

func (m recoveryMatcher) isRecoveryPath(absPath string) bool {
	return len(m.recoveryPaths) > 0 && m.recoveryPaths[normAbsKey(absPath)]
}

func (m recoveryMatcher) isRecoveredOrig(absPath, syncFileID string) bool {
	if syncFileID != "" && m.syncFileIDs[syncFileID] {
		return true
	}
	return len(m.origPaths) > 0 && m.origPaths[normAbsKey(absPath)]
}

func isCaseOnlyRename(srcAbs, dstAbs string) bool {
	return srcAbs != dstAbs && strings.EqualFold(srcAbs, dstAbs)
}

func sameFileOnDisk(a, b string) bool {
	sa, ea := os.Lstat(a)
	if ea != nil {
		return false
	}
	sb, eb := os.Lstat(b)
	if eb != nil {
		return false
	}
	return os.SameFile(sa, sb)
}

// commitFileMove persists the file's updated location while bumping path_rev
// and per-library sync_seq so peers replay the move locally without downloading.
func commitFileMove(ctx context.Context, store *storage.Store, fileID identity.FileID, rootPath, relPath string) error {
	sf, err := store.GetSyncMediaFile(ctx, fileID)
	if err != nil {
		return err
	}
	newRev, err := store.NextLamport(ctx, sf.PathRev)
	if err != nil {
		return err
	}
	_, err = store.ApplySyncFileMove(ctx, fileID, rootPath, relPath, newRev, store.LocalNode(), true)
	return err
}

// ApplyPlan writes the recovery journal to media.db before moving any bytes,
// executes all ready operations (same-volume atomic rename or cross-volume
// copy -> SHA-256 verify -> commit -> cleanup), and skips all conflicts safely.
// Inputs: ctx, store, plan, and forceCrossVolume (true to test copy-verify-commit on single disk).
// Returns: committed OrganizeBatch record or an error.
func ApplyPlan(ctx context.Context, store *storage.Store, plan Plan, forceCrossVolume bool) (storage.OrganizeBatch, error) {
	return ApplyPlanWithProgress(ctx, store, plan, forceCrossVolume, nil)
}

// ApplyPlanWithProgress executes ApplyPlan while invoking onProgress (when
// non-nil) before and after each pending operation with updated counts and
// percentage. Files located inside internal recovery/staging directories or
// already removed/moved into recovery since preview are skipped safely without
// overwriting or counting as failures.
// Inputs: ctx, store, plan, forceCrossVolume, and optional onProgress callback.
// Returns: committed OrganizeBatch record or an error.
func ApplyPlanWithProgress(ctx context.Context, store *storage.Store, plan Plan, forceCrossVolume bool, onProgress func(ApplyProgress)) (storage.OrganizeBatch, error) {
	var ops []storage.OrganizeOp
	total := 0
	for _, it := range plan.Items {
		if it.Status == "noop" {
			continue
		}
		opStatus := "pending"
		if it.Status == "skipped_conflict" {
			opStatus = "skipped_conflict"
		} else {
			total++
		}
		ops = append(ops, storage.OrganizeOp{
			OpID:        it.OpID,
			FileID:      it.FileID,
			SrcRoot:     it.SrcRoot,
			SrcRel:      it.SrcRel,
			DstRoot:     it.DstRoot,
			DstRel:      it.DstRel,
			CrossVolume: it.CrossVolume || forceCrossVolume,
			Companions:  it.Companions,
			ContentHash: it.ContentHash,
			Status:      opStatus,
			Reason:      it.Reason,
		})
	}
	if len(ops) == 0 {
		return storage.OrganizeBatch{}, errors.New("organize: no pending operations to apply")
	}

	// Write recovery journal BEFORE touching any files on disk.
	batch, err := store.CreateOrganizeBatch(ctx, storage.OrganizeBatch{
		LibraryID:     string(plan.LibraryID),
		LibraryName:   plan.LibraryName,
		Template:      plan.Template,
		Status:        "running",
		ConflictCount: plan.ConflictCount,
	}, ops)
	if err != nil {
		return storage.OrganizeBatch{}, err
	}

	recMatcher := loadActiveRecoveryMatcher(ctx, store, plan.LibraryID)
	moved := 0
	conflicts := plan.ConflictCount
	failed := 0
	skipped := 0
	done := 0
	emit := func(currentName string) {
		if onProgress == nil {
			return
		}
		pct := 0
		if total > 0 {
			pct = done * 100 / total
			if pct > 100 {
				pct = 100
			}
		} else {
			pct = 100
		}
		onProgress(ApplyProgress{
			Done:        done,
			Total:       total,
			Moved:       moved,
			Conflicts:   conflicts,
			Failed:      failed,
			Skipped:     skipped,
			Percent:     pct,
			CurrentName: currentName,
		})
	}
	if total > 0 {
		emit("")
	}

	for _, op := range ops {
		if op.Status == "skipped_conflict" {
			continue
		}
		baseName := filepath.Base(filepath.FromSlash(op.SrcRel))
		if baseName == "." || baseName == "/" {
			baseName = ""
		}
		// Emit before starting each op so callers show the active filename during
		// slow hashing/copies and can honor pause requests before moving files.
		emit(baseName)
		if err := ctx.Err(); err != nil {
			status := "failed"
			if moved > 0 {
				status = "partial_failure"
			}
			_ = store.UpdateOrganizeBatchCounts(context.Background(), batch.BatchID, status, moved, conflicts, failed+1)
			batch.Status = status
			batch.MovedCount = moved
			batch.ConflictCount = conflicts
			batch.FailedCount = failed + 1
			return batch, err
		}

		func() {
			defer func() {
				done++
				emit(baseName)
			}()

			srcAbs := filepath.Clean(filepath.Join(op.SrcRoot, filepath.FromSlash(op.SrcRel)))
			dstAbs := filepath.Clean(filepath.Join(op.DstRoot, filepath.FromSlash(op.DstRel)))
			if isInternalPath(op.SrcRoot) || isInternalPath(op.SrcRel) || recMatcher.isRecoveryPath(srcAbs) {
				skipped++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_recovery", "skipped_recovery", "file is in recovery area", nil)
				return
			}
			if _, err := safefs.PathWithinRoot(op.SrcRoot, srcAbs); err != nil {
				failed++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", err.Error(), nil)
				return
			}
			if _, err := safefs.PathWithinRoot(op.DstRoot, dstAbs); err != nil {
				failed++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", err.Error(), nil)
				return
			}

			// Skip files moved into recovery or removed/marked unavailable after preview.
			// Preserve failure reporting if the DB row vanished while the source file
			// is still sitting on disk.
			if sf, dbErr := store.GetSyncMediaFile(ctx, op.FileID); dbErr == nil {
				if !sf.Available {
					skipped++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_removed", "skipped_removed", "file is unavailable since preview", nil)
					return
				}
				if recMatcher.isRecoveredOrig(srcAbs, sf.SyncFileID) && fileAbsent(srcAbs) {
					skipped++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_recovery", "skipped_recovery", "file was moved to recovery since preview", nil)
					return
				}
				if normAbsKey(filepath.Join(filepath.Clean(sf.RootPath), filepath.FromSlash(sf.RelPath))) != normAbsKey(srcAbs) {
					conflicts++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_conflict", "skipped_conflict", "source path changed since preview", nil)
					return
				}
			} else if fileAbsent(srcAbs) {
				skipped++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_removed", "skipped_removed", "file was moved to recovery or removed since preview", nil)
				return
			}

			caseOnly := isCaseOnlyRename(srcAbs, dstAbs) && sameFileOnDisk(srcAbs, dstAbs)

			// Verify source identity has not changed since planning (when hashed).
			srcHash := op.ContentHash
			if srcHash != "" {
				curHash, herr := probe.HashFile(ctx, srcAbs)
				if herr != nil {
					failed++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "source unreadable: "+herr.Error(), nil)
					return
				}
				if !strings.EqualFold(curHash, srcHash) {
					failed++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "source file changed since plan", nil)
					return
				}
			} else if op.CrossVolume && !caseOnly {
				h, herr := probe.HashFile(ctx, srcAbs)
				if herr != nil {
					failed++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "source unreadable: "+herr.Error(), nil)
					return
				}
				srcHash = h
			}

			// Re-check destination immediately before move so we never overwrite,
			// permitting same-file case-only renames through safefs's two-hop helper.
			if _, statErr := os.Lstat(dstAbs); statErr == nil && !caseOnly {
				conflicts++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_conflict", "skipped_conflict", "destination appeared before move", nil)
				return
			}
			if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
				failed++
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", err.Error(), nil)
				return
			}

			// Stage primary file. Cross-volume keeps srcAbs intact until AFTER DB commit!
			usedCopy := op.CrossVolume && !caseOnly
			if !usedCopy {
				err := safefs.LinkOrMoveNoOverwrite(srcAbs, dstAbs)
				if errors.Is(err, os.ErrExist) {
					conflicts++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_conflict", "skipped_conflict", "destination already exists", nil)
					return
				}
				if err != nil {
					if caseOnly {
						failed++
						_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", err.Error(), nil)
						return
					}
					usedCopy = true
				}
			}
			if usedCopy {
				h, err := safefs.StageCopyNoOverwrite(ctx, srcAbs, dstAbs, srcHash)
				if errors.Is(err, os.ErrExist) {
					conflicts++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "skipped_conflict", "skipped_conflict", "destination already exists", nil)
					return
				}
				if err != nil {
					failed++
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", err.Error(), nil)
					return
				}
				srcHash = h
			}
			stage := "moved"
			if usedCopy {
				stage = "copied"
			}
			_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "running", stage, "", nil)

			// Stage/move companion sidecars (NFO, cover, subtitles) without overwriting,
			// recording each one that actually moved so Undo only reverses those.
			type stagedComp struct {
				move     storage.CompanionMove
				srcAbs   string
				dstAbs   string
				usedCopy bool
				hash     string
			}
			var movedComps []storage.CompanionMove
			var stagedComps []stagedComp
			for _, comp := range op.Companions {
				cSrc := filepath.Clean(filepath.Join(op.SrcRoot, filepath.FromSlash(comp.SrcRel)))
				cDst := filepath.Clean(filepath.Join(op.DstRoot, filepath.FromSlash(comp.DstRel)))
				if _, statErr := os.Lstat(cSrc); statErr != nil {
					continue
				}
				compCaseOnly := isCaseOnlyRename(cSrc, cDst) && sameFileOnDisk(cSrc, cDst)
				if _, statErr := os.Lstat(cDst); statErr == nil && !compCaseOnly {
					continue
				}
				_ = os.MkdirAll(filepath.Dir(cDst), 0o755)
				if usedCopy && !compCaseOnly {
					ch, cerr := safefs.StageCopyNoOverwrite(ctx, cSrc, cDst, "")
					if cerr == nil {
						movedComps = append(movedComps, comp)
						stagedComps = append(stagedComps, stagedComp{comp, cSrc, cDst, true, ch})
					}
				} else {
					if cerr := safefs.LinkOrMoveNoOverwrite(cSrc, cDst); cerr == nil {
						movedComps = append(movedComps, comp)
						stagedComps = append(stagedComps, stagedComp{comp, cSrc, cDst, false, ""})
					}
				}
			}
			_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "running", stage, "", movedComps)

			// Commit DB (with bumped path_rev + sync_seq) BEFORE removing cross-volume source!
			if err := commitFileMove(ctx, store, op.FileID, op.DstRoot, op.DstRel); err != nil {
				failed++
				rolledBack := false
				if usedCopy {
					if curDst, herr := probe.HashFile(ctx, dstAbs); herr == nil && strings.EqualFold(curDst, srcHash) {
						_ = os.Remove(dstAbs)
						for _, sc := range stagedComps {
							_ = os.Remove(sc.dstAbs)
						}
						PruneEmptyParentDirs(filepath.Dir(dstAbs), op.DstRoot)
						rolledBack = true
					}
				} else {
					if rerr := safefs.LinkOrMoveNoOverwrite(dstAbs, srcAbs); rerr == nil {
						for i := len(stagedComps) - 1; i >= 0; i-- {
							_ = safefs.LinkOrMoveNoOverwrite(stagedComps[i].dstAbs, stagedComps[i].srcAbs)
						}
						PruneEmptyParentDirs(filepath.Dir(dstAbs), op.DstRoot)
						rolledBack = true
					}
				}
				if rolledBack {
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "db commit failed (rolled back): "+err.Error(), nil)
				} else {
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", stage, "db commit failed: "+err.Error(), movedComps)
				}
				return
			}
			_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "done", "db_committed", "", movedComps)

			// Cleanup source ONLY AFTER DB commit succeeds and destination is verified.
			if usedCopy {
				if curDst, herr := probe.HashFile(ctx, dstAbs); herr == nil && strings.EqualFold(curDst, srcHash) {
					_ = os.Remove(srcAbs)
				}
				for _, sc := range stagedComps {
					if !sc.usedCopy {
						continue
					}
					if curC, herr := probe.HashFile(ctx, sc.dstAbs); herr == nil && strings.EqualFold(curC, sc.hash) {
						_ = os.Remove(sc.srcAbs)
					}
				}
			}
			_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "done", "done", "", movedComps)
			PruneEmptyParentDirs(filepath.Dir(srcAbs), op.SrcRoot)
			moved++
		}()
	}

	status := "committed"
	if failed > 0 && moved > 0 {
		status = "partial_failure"
	} else if failed > 0 && moved == 0 {
		status = "failed"
	}
	batch.Status = status
	batch.MovedCount = moved
	batch.ConflictCount = conflicts
	batch.FailedCount = failed
	if err := store.UpdateOrganizeBatchCounts(ctx, batch.BatchID, status, moved, conflicts, failed); err != nil {
		return batch, err
	}
	return batch, nil
}

// UndoBatch reverses every completed or partially moved operation in batchID,
// restoring media files, actually-moved companion sidecars, and media.db
// locations (bumping path_rev + sync_seq) without ever overwriting newly
// created files.
func UndoBatch(ctx context.Context, store *storage.Store, batchID string) error {
	ops, err := store.ListOrganizeOps(ctx, batchID)
	if err != nil {
		return err
	}
	restored := 0
	undoFailed := 0
	var firstErr error
	recordErr := func(err error) {
		undoFailed++
		if firstErr == nil {
			firstErr = err
		}
	}
	for i := len(ops) - 1; i >= 0; i-- {
		op := ops[i]
		if op.Status == "undone" || op.Status == "skipped_conflict" || op.Status == "pending" {
			continue
		}
		actionable := op.Status == "done" || op.Stage == "copied" || op.Stage == "moved" || op.Stage == "db_committed"
		if !actionable {
			continue
		}
		dstAbs := filepath.Clean(filepath.Join(op.DstRoot, filepath.FromSlash(op.DstRel)))
		srcAbs := filepath.Clean(filepath.Join(op.SrcRoot, filepath.FromSlash(op.SrcRel)))
		comps := op.CompanionsMoved
		if len(comps) == 0 && op.Status == "done" && (op.Stage == "" || op.Stage == "done") {
			comps = op.Companions
		}

		if op.Stage == "copied" {
			if _, serr := os.Stat(srcAbs); serr == nil {
				if op.ContentHash == "" {
					_ = os.Remove(dstAbs)
				} else if curDst, herr := probe.HashFile(ctx, dstAbs); herr == nil && strings.EqualFold(curDst, op.ContentHash) {
					_ = os.Remove(dstAbs)
				}
				for _, comp := range comps {
					_ = os.Remove(filepath.Join(op.DstRoot, filepath.FromSlash(comp.DstRel)))
				}
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "undone", "undone", "", nil)
				PruneEmptyParentDirs(filepath.Dir(dstAbs), op.DstRoot)
				restored++
				continue
			}
		}

		// Verify destination content hasn't been replaced by an unrelated file.
		if op.ContentHash != "" {
			if curDst, herr := probe.HashFile(ctx, dstAbs); herr != nil {
				recordErr(fmt.Errorf("organize: cannot undo %s: destination missing or unreadable: %w", op.DstRel, herr))
				continue
			} else if !strings.EqualFold(curDst, op.ContentHash) {
				recordErr(fmt.Errorf("organize: cannot undo %s: destination content changed since move", op.DstRel))
				continue
			}
		}

		caseOnly := isCaseOnlyRename(dstAbs, srcAbs) && sameFileOnDisk(dstAbs, srcAbs)
		if _, statErr := os.Lstat(srcAbs); statErr == nil && !caseOnly {
			if op.Stage == "db_committed" && op.ContentHash != "" {
				if curSrc, herr := probe.HashFile(ctx, srcAbs); herr == nil && strings.EqualFold(curSrc, op.ContentHash) {
					if err := commitFileMove(ctx, store, op.FileID, op.SrcRoot, op.SrcRel); err != nil {
						recordErr(err)
						continue
					}
					_ = os.Remove(dstAbs)
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "undone", "undone", "", nil)
					PruneEmptyParentDirs(filepath.Dir(dstAbs), op.DstRoot)
					restored++
					continue
				}
			}
			recordErr(fmt.Errorf("organize: cannot undo %s because original path is now occupied", op.SrcRel))
			continue
		}
		if err := os.MkdirAll(filepath.Dir(srcAbs), 0o755); err != nil {
			recordErr(err)
			continue
		}
		usedCopy := op.CrossVolume && !caseOnly
		if !usedCopy {
			if err := safefs.LinkOrMoveNoOverwrite(dstAbs, srcAbs); err != nil {
				if errors.Is(err, os.ErrExist) {
					recordErr(fmt.Errorf("organize: cannot undo %s: original path occupied", op.SrcRel))
					continue
				}
				if caseOnly {
					recordErr(err)
					continue
				}
				usedCopy = true
			}
		}
		var verifiedHash string
		if usedCopy {
			h, err := safefs.StageCopyNoOverwrite(ctx, dstAbs, srcAbs, op.ContentHash)
			if err != nil {
				recordErr(err)
				continue
			}
			verifiedHash = h
		}
		var compCopies []string
		for _, comp := range comps {
			cDst := filepath.Clean(filepath.Join(op.DstRoot, filepath.FromSlash(comp.DstRel)))
			cSrc := filepath.Clean(filepath.Join(op.SrcRoot, filepath.FromSlash(comp.SrcRel)))
			if _, statErr := os.Lstat(cDst); statErr != nil {
				continue
			}
			compCaseOnly := isCaseOnlyRename(cDst, cSrc) && sameFileOnDisk(cDst, cSrc)
			if _, statErr := os.Lstat(cSrc); statErr == nil && !compCaseOnly {
				continue
			}
			_ = os.MkdirAll(filepath.Dir(cSrc), 0o755)
			if usedCopy && !compCaseOnly {
				if _, cerr := safefs.StageCopyNoOverwrite(ctx, cDst, cSrc, ""); cerr == nil {
					compCopies = append(compCopies, cDst)
				}
			} else {
				_ = safefs.LinkOrMoveNoOverwrite(cDst, cSrc)
			}
		}
		if op.Stage == "done" || op.Stage == "db_committed" || op.Stage == "" {
			if err := commitFileMove(ctx, store, op.FileID, op.SrcRoot, op.SrcRel); err != nil {
				recordErr(err)
				continue
			}
		}
		if usedCopy {
			if curSrc, herr := probe.HashFile(ctx, srcAbs); herr == nil && strings.EqualFold(curSrc, verifiedHash) {
				_ = os.Remove(dstAbs)
			}
			for _, cDst := range compCopies {
				_ = os.Remove(cDst)
			}
		}
		_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "undone", "undone", "", nil)
		PruneEmptyParentDirs(filepath.Dir(dstAbs), op.DstRoot)
		restored++
	}
	batchStatus := "undone"
	if undoFailed > 0 {
		batchStatus = "undo_partial"
	}
	if err := store.UpdateOrganizeBatchCounts(ctx, batchID, batchStatus, restored, 0, undoFailed); err != nil {
		return err
	}
	return firstErr
}

// RecoverInterrupted reconciles any organize_ops left in an intermediate journal
// stage ("copied", "moved", "db_committed") after a crash or power loss.
func RecoverInterrupted(ctx context.Context, store *storage.Store) int {
	ops, err := store.ListIncompleteOrganizeOps(ctx)
	if err != nil {
		return 0
	}
	recovered := 0
	for _, op := range ops {
		srcAbs := filepath.Join(op.SrcRoot, filepath.FromSlash(op.SrcRel))
		dstAbs := filepath.Join(op.DstRoot, filepath.FromSlash(op.DstRel))
		switch op.Stage {
		case "db_committed":
			if _, serr := os.Stat(srcAbs); serr == nil {
				if curDst, herr := probe.HashFile(ctx, dstAbs); herr == nil && (op.ContentHash == "" || strings.EqualFold(curDst, op.ContentHash)) {
					_ = os.Remove(srcAbs)
				}
			}
			_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "done", "done", "", op.CompanionsMoved)
			recovered++
		case "copied":
			if _, serr := os.Stat(srcAbs); serr == nil {
				_ = os.Remove(dstAbs)
				for _, c := range op.CompanionsMoved {
					_ = os.Remove(filepath.Join(op.DstRoot, filepath.FromSlash(c.DstRel)))
				}
				_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "rolled back after interruption", nil)
				recovered++
			}
		case "moved":
			if _, serr := os.Lstat(srcAbs); errors.Is(serr, os.ErrNotExist) {
				if err := safefs.LinkOrMoveNoOverwrite(dstAbs, srcAbs); err == nil {
					for i := len(op.CompanionsMoved) - 1; i >= 0; i-- {
						c := op.CompanionsMoved[i]
						_ = safefs.LinkOrMoveNoOverwrite(filepath.Join(op.DstRoot, filepath.FromSlash(c.DstRel)), filepath.Join(op.SrcRoot, filepath.FromSlash(c.SrcRel)))
					}
					_ = store.UpdateOrganizeOpProgress(ctx, op.OpID, "failed", "failed", "rolled back after interruption", nil)
					recovered++
				}
			}
		}
	}
	return recovered
}

// FindCompanionMoves lists sidecar NFO, subtitle, and poster files paired with
// srcRel inside root, mapping each to its corresponding relative path for dstRel.
// Inputs: root folder, srcRel, dstRel, allowSameRel (true for cross-library moves
// that keep the same relative path), optional claimedSrc deduplication map, and
// optional dirCache.
// Returns: matching companion moves without stealing sidecars belonging to sibling videos.
func FindCompanionMoves(root, srcRel, dstRel string, allowSameRel bool, claimedSrc map[string]bool, dirCache map[string][]os.DirEntry) []storage.CompanionMove {
	srcDir := filepath.Dir(filepath.FromSlash(srcRel))
	dstDir := filepath.Dir(filepath.FromSlash(dstRel))
	srcStem := strings.TrimSuffix(filepath.Base(srcRel), filepath.Ext(srcRel))
	dstStem := strings.TrimSuffix(filepath.Base(dstRel), filepath.Ext(dstRel))
	srcDirAbs := filepath.Clean(filepath.Join(root, srcDir))

	entries, ok := dirCache[srcDirAbs]
	if !ok {
		entries, _ = os.ReadDir(srcDirAbs)
		dirCache[srcDirAbs] = entries
	}

	otherVideoStems := map[string]bool{}
	lowSrcStem := strings.ToLower(srcStem)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if IsVideoExt(filepath.Ext(e.Name())) {
			st := strings.ToLower(strings.TrimSuffix(e.Name(), filepath.Ext(e.Name())))
			if st != lowSrcStem {
				otherVideoStems[st] = true
			}
		}
	}

	var out []storage.CompanionMove
	addIfExists := func(srcName, dstName, kind string) {
		relSrc := filepath.ToSlash(filepath.Join(srcDir, srcName))
		relDst := filepath.ToSlash(filepath.Join(dstDir, dstName))
		if !allowSameRel && relSrc == relDst {
			return
		}
		claimKey := strings.ToLower(filepath.Clean(filepath.Join(root, filepath.FromSlash(relSrc))))
		if claimedSrc != nil && claimedSrc[claimKey] {
			return
		}
		if st, err := os.Lstat(filepath.Join(root, filepath.FromSlash(relSrc))); err == nil && !st.IsDir() {
			out = append(out, storage.CompanionMove{SrcRel: relSrc, DstRel: relDst, Kind: kind})
			if claimedSrc != nil {
				claimedSrc[claimKey] = true
			}
		}
	}

	addIfExists(srcStem+".nfo", dstStem+".nfo", "nfo")

	// Match exact and language-tagged subtitles (e.g. -1.srt, -1.zh.srt) while
	// refusing to steal a sidecar whose stem belongs to a sibling video file.
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		ext := strings.ToLower(filepath.Ext(name))
		if !isSubtitleExt(ext) {
			continue
		}
		if len(name) <= len(srcStem) || name[len(srcStem)] != '.' || !strings.EqualFold(name[:len(srcStem)], srcStem) {
			continue
		}
		entryStem := strings.ToLower(strings.TrimSuffix(name, filepath.Ext(name)))
		if entryStem != lowSrcStem && otherVideoStems[entryStem] {
			continue
		}
		suffix := name[len(srcStem):]
		addIfExists(name, dstStem+suffix, "subtitle")
	}

	for _, coverExt := range []string{".jpg", ".jpeg", ".png", ".webp"} {
		addIfExists(srcStem+"-poster"+coverExt, dstStem+"-poster"+coverExt, "cover")
		addIfExists("poster"+coverExt, "poster"+coverExt, "cover")
	}
	return out
}

func isSubtitleExt(ext string) bool {
	switch ext {
	case ".srt", ".ass", ".ssa", ".vtt", ".sub", ".sup", ".idx":
		return true
	default:
		return false
	}
}

// IsVideoExt reports whether ext (with leading dot) is a recognized video extension.
func IsVideoExt(ext string) bool {
	switch strings.ToLower(ext) {
	case ".mp4", ".mkv", ".mov", ".avi", ".wmv", ".webm", ".m4v", ".ts", ".m2ts",
		".flv", ".rmvb", ".vob", ".mpg", ".mpeg", ".3gp", ".iso":
		return true
	default:
		return false
	}
}

// PruneEmptyParentDirs removes empty directories walking upward from dir until
// stopRoot (never removing stopRoot itself or any non-empty directory).
func PruneEmptyParentDirs(dir, stopRoot string) {
	stop := filepath.Clean(stopRoot)
	cur := filepath.Clean(dir)
	for cur != stop && strings.HasPrefix(strings.ToLower(cur), strings.ToLower(stop)+string(filepath.Separator)) {
		entries, err := os.ReadDir(cur)
		if err != nil || len(entries) > 0 {
			break
		}
		if err := os.Remove(cur); err != nil {
			break
		}
		cur = filepath.Dir(cur)
	}
}

func sameVolume(a, b string) bool {
	va := strings.ToUpper(filepath.VolumeName(filepath.Clean(a)))
	vb := strings.ToUpper(filepath.VolumeName(filepath.Clean(b)))
	return va == vb
}

// detectPartNumber returns the positive multi-part index using a persisted
// partNum first, falling back to identity.ParseCode on the filename stem
// (supporting -1, _1, __2, -_3, -01, -1_C, cd1, part2, etc.), or 0 if single-part.
func detectPartNumber(relPath string, partNum int) int {
	if partNum > 0 {
		return partNum
	}
	base := filepath.Base(relPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if parsed := identity.ParseCode(stem); parsed.Part > 0 {
		return parsed.Part
	}
	return 0
}

// detectSubtitleTag returns "C" when the filename, immediate parent folder, or
// non-default edition label carries a Chinese-subtitle release trait.
func detectSubtitleTag(relSlash, editionLabel string) string {
	norm := strings.Trim(strings.ReplaceAll(strings.TrimSpace(relSlash), `\`, "/"), "/")
	parts := strings.Split(norm, "/")
	base := ""
	if len(parts) > 0 {
		base = parts[len(parts)-1]
	}
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if identity.ExtractReleaseTraits(stem).ChineseSub {
		return "C"
	}
	if len(parts) >= 2 && identity.ExtractReleaseTraits(parts[len(parts)-2]).ChineseSub {
		return "C"
	}
	if ed := strings.TrimSpace(editionLabel); ed != "" && !strings.EqualFold(ed, "Original") {
		if identity.ExtractReleaseTraits(ed).ChineseSub {
			return "C"
		}
	}
	return ""
}

func resolutionLabel(height int) string {
	switch {
	case height >= 2160:
		return "4K"
	case height >= 1080:
		return "1080p"
	case height >= 720:
		return "720p"
	default:
		return ""
	}
}

func fallback(v, def string) string {
	if s := strings.TrimSpace(v); s != "" {
		return s
	}
	return def
}

func sanitizeMinimal(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == '/' || r == '\\' {
			b.WriteRune(' ')
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(reMultiSpace.ReplaceAllString(b.String(), " "))
}

func sanitizeSegment(s string, maxRunes int) string {
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 || r == 0x7f || strings.ContainsRune(`<>:"/\|?*`, r) {
			b.WriteRune(' ')
			continue
		}
		b.WriteRune(r)
	}
	out := strings.TrimSpace(reMultiSpace.ReplaceAllString(b.String(), " "))
	out = strings.TrimRight(out, ". ")
	out = trimRunes(out, maxRunes)
	out = strings.TrimRight(out, ". ")
	if winReservedName[strings.ToUpper(out)] {
		out = "_" + out
	}
	return out
}

func sanitizeFilename(name string, maxRunes int) string {
	ext := filepath.Ext(name)
	base := strings.TrimSuffix(name, ext)
	base = sanitizeSegment(base, maxRunes-len(ext))
	if base == "" {
		base = "file"
	}
	return base + ext
}

func trimRunes(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	var b strings.Builder
	n := 0
	for _, r := range s {
		if n >= max {
			break
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}
