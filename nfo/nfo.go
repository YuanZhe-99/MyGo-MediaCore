// Package nfo parses and writes Kodi-compatible <movie>
// NFO sidecar files and discovers companion poster images inside a library root.
package nfo

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// Performer represents one cast member listed in an NFO file.
type Performer struct {
	Name string
	Role string
}

// Metadata holds parsed fields from a <movie> NFO document.
// Notes: ConflictingCodes is non-empty when <uniqueid>, <num>, and <id> yield
// different canonical catalog codes, signaling callers that a disagreement was
// observed. When conflicting, Code and Namespace are resolved deterministically
// by preferring explicit <num>, then a single unambiguous <uniqueid default="true">,
// and otherwise left empty.
type Metadata struct {
	Namespace        string
	Code             string
	ConflictingCodes []string
	Title            string
	OriginalTitle    string
	SortTitle        string
	Studio           string
	Publisher        string
	Series           string
	ReleaseDate      string
	Synopsis         string
	RuntimeMinutes   int
	Rating           float64
	Performers       []Performer
	Tags             []string
}

type xmlUniqueID struct {
	Type    string `xml:"type,attr"`
	Default bool   `xml:"default,attr"`
	Value   string `xml:",chardata"`
}

type xmlActor struct {
	Name string `xml:"name"`
	Role string `xml:"role"`
}

// xmlSet accepts both Kodi <set><name>X</name></set> and flat <set>X</set>.
type xmlSet struct {
	Name string
}

func (s *xmlSet) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var raw struct {
		Name string `xml:"name"`
		Text string `xml:",chardata"`
	}
	if err := d.DecodeElement(&raw, &start); err != nil {
		return err
	}
	if v := strings.TrimSpace(raw.Name); v != "" {
		s.Name = v
	} else {
		s.Name = strings.TrimSpace(raw.Text)
	}
	return nil
}

type xmlMovie struct {
	XMLName       xml.Name      `xml:"movie"`
	UniqueIDs     []xmlUniqueID `xml:"uniqueid"`
	Num           string        `xml:"num"`
	ID            string        `xml:"id"`
	Title         string        `xml:"title"`
	OriginalTitle string        `xml:"originaltitle"`
	SortTitle     string        `xml:"sorttitle"`
	Studio        string        `xml:"studio"`
	Maker         string        `xml:"maker"`
	Label         string        `xml:"label"`
	Publisher     string        `xml:"publisher"`
	Set           xmlSet        `xml:"set"`
	Premiered     string        `xml:"premiered"`
	ReleaseDate   string        `xml:"releasedate"`
	Year          string        `xml:"year"`
	Plot          string        `xml:"plot"`
	Outline       string        `xml:"outline"`
	Runtime       string        `xml:"runtime"`
	Rating        string        `xml:"rating"`
	Genres        []string      `xml:"genre"`
	Tags          []string      `xml:"tag"`
	Actors        []xmlActor    `xml:"actor"`
}

// ReadFile opens and parses an NFO file from disk.
func ReadFile(path string) (Metadata, error) {
	f, err := os.Open(path)
	if err != nil {
		return Metadata{}, err
	}
	defer f.Close()
	return Parse(io.LimitReader(f, 4<<20))
}

// Parse decodes a <movie> NFO XML stream into Metadata.
// Inputs: r, XML bytes (optional UTF-8 BOM is stripped).
// Returns: normalized Metadata or an error on malformed XML.
func Parse(r io.Reader) (Metadata, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return Metadata{}, err
	}
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	var doc xmlMovie
	if err := xml.Unmarshal(data, &doc); err != nil {
		return Metadata{}, fmt.Errorf("nfo: parse xml: %w", err)
	}

	var m Metadata
	m.Title = strings.TrimSpace(doc.Title)
	m.OriginalTitle = strings.TrimSpace(doc.OriginalTitle)
	m.SortTitle = strings.TrimSpace(doc.SortTitle)
	m.Studio = firstNonEmpty(doc.Studio, doc.Maker)
	m.Publisher = firstNonEmpty(doc.Publisher, doc.Label)
	m.Series = strings.TrimSpace(doc.Set.Name)
	m.ReleaseDate = firstNonEmpty(doc.Premiered, doc.ReleaseDate, doc.Year)
	m.Synopsis = firstNonEmpty(doc.Plot, doc.Outline)

	if rt := strings.TrimSpace(doc.Runtime); rt != "" {
		rt = strings.TrimSuffix(strings.ToLower(rt), "min")
		if n, err := strconv.Atoi(strings.TrimSpace(rt)); err == nil && n > 0 {
			m.RuntimeMinutes = n
		}
	}
	if rstr := strings.TrimSpace(doc.Rating); rstr != "" {
		if v, err := strconv.ParseFloat(rstr, 64); err == nil && v >= 0 {
			m.Rating = v
		}
	}

	// Merge <genre> and <tag> with case-insensitive deduplication.
	seenTag := map[string]bool{}
	for _, raw := range append(doc.Genres, doc.Tags...) {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		k := strings.ToLower(t)
		if !seenTag[k] {
			seenTag[k] = true
			m.Tags = append(m.Tags, t)
		}
	}

	seenActor := map[string]bool{}
	for _, a := range doc.Actors {
		name := strings.TrimSpace(a.Name)
		if name == "" {
			continue
		}
		k := strings.ToLower(name)
		if !seenActor[k] {
			seenActor[k] = true
			m.Performers = append(m.Performers, Performer{Name: name, Role: strings.TrimSpace(a.Role)})
		}
	}

	// Collect candidate catalog codes from <uniqueid>, <num>, and <id>.
	var candidates []string
	var defaultUIDParsed identity.ParsedCode
	defaultUIDAmbiguous := false
	for _, u := range doc.UniqueIDs {
		v := strings.TrimSpace(u.Value)
		if v == "" {
			continue
		}
		candidates = append(candidates, v)
		if u.Default && !defaultUIDAmbiguous {
			if p := identity.ParseCode(v); p.Matched {
				if !defaultUIDParsed.Matched {
					defaultUIDParsed = p
				} else if defaultUIDParsed.Namespace != p.Namespace || defaultUIDParsed.Code != p.Code {
					defaultUIDParsed = identity.ParsedCode{}
					defaultUIDAmbiguous = true
				}
			}
		}
	}
	var numParsed identity.ParsedCode
	if v := strings.TrimSpace(doc.Num); v != "" {
		candidates = append(candidates, v)
		numParsed = identity.ParseCode(v)
	}
	if v := strings.TrimSpace(doc.ID); v != "" {
		candidates = append(candidates, v)
	}

	seenCode := map[string]identity.ParsedCode{}
	var order []string
	for _, c := range candidates {
		p := identity.ParseCode(c)
		if !p.Matched {
			continue
		}
		key := p.Namespace + ":" + p.Code
		if _, ok := seenCode[key]; !ok {
			seenCode[key] = p
			order = append(order, key)
		}
	}
	if len(order) == 1 {
		p := seenCode[order[0]]
		m.Namespace = p.Namespace
		m.Code = p.Code
	} else if len(order) > 1 {
		for _, k := range order {
			m.ConflictingCodes = append(m.ConflictingCodes, seenCode[k].Code)
		}
		switch {
		case numParsed.Matched:
			m.Namespace = numParsed.Namespace
			m.Code = numParsed.Code
		case defaultUIDParsed.Matched:
			m.Namespace = defaultUIDParsed.Namespace
			m.Code = defaultUIDParsed.Code
		}
	}
	return m, nil
}

// WriteFileAtomic writes Metadata as a Kodi-compatible <movie> NFO.
// Inputs: path, Metadata m, and overwrite flag.
// Returns: os.ErrExist if path already exists and overwrite is false.
// Side effects: atomically writes <path>.tmp and renames it to path.
func WriteFileAtomic(path string, m Metadata, overwrite bool) error {
	if !overwrite {
		if _, err := os.Stat(path); err == nil {
			return os.ErrExist
		}
	}
	type outSet struct {
		Name string `xml:"name"`
	}
	type outMovie struct {
		XMLName       xml.Name     `xml:"movie"`
		Title         string       `xml:"title,omitempty"`
		OriginalTitle string       `xml:"originaltitle,omitempty"`
		Num           string       `xml:"num,omitempty"`
		UniqueID      *xmlUniqueID `xml:"uniqueid,omitempty"`
		Studio        string       `xml:"studio,omitempty"`
		Publisher     string       `xml:"publisher,omitempty"`
		Set           *outSet      `xml:"set,omitempty"`
		Premiered     string       `xml:"premiered,omitempty"`
		Plot          string       `xml:"plot,omitempty"`
		Runtime       int          `xml:"runtime,omitempty"`
		Tags          []string     `xml:"tag,omitempty"`
		Actors        []xmlActor   `xml:"actor,omitempty"`
	}
	out := outMovie{
		Title:         m.Title,
		OriginalTitle: m.OriginalTitle,
		Num:           m.Code,
		Studio:        m.Studio,
		Publisher:     m.Publisher,
		Premiered:     m.ReleaseDate,
		Plot:          m.Synopsis,
		Runtime:       m.RuntimeMinutes,
		Tags:          m.Tags,
	}
	if m.Code != "" {
		out.UniqueID = &xmlUniqueID{Type: "code", Default: true, Value: m.Code}
	}
	if m.Series != "" {
		out.Set = &outSet{Name: m.Series}
	}
	for _, p := range m.Performers {
		out.Actors = append(out.Actors, xmlActor{Name: p.Name, Role: p.Role})
	}

	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	enc := xml.NewEncoder(&buf)
	enc.Indent("", "  ")
	if err := enc.Encode(out); err != nil {
		return err
	}
	buf.WriteByte('\n')

	tmpFile, tmp, err := safefs.CreateTempExclusive(filepath.Dir(path), filepath.Base(path)+".tmp-")
	if err != nil {
		return err
	}
	_, werr := tmpFile.Write(buf.Bytes())
	serr := tmpFile.Sync()
	cerr := tmpFile.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if !overwrite {
		if err := safefs.LinkOrMoveNoOverwrite(tmp, path); err != nil {
			_ = os.Remove(tmp)
			return err
		}
		return nil
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// FindCompanionNFO returns the path to <stem>.nfo, <folder>.nfo (when videoPath
// is inside a dedicated subfolder below libraryRoot), or movie.nfo beside
// videoPath if present and inside libraryRoot, or "" otherwise.
func FindCompanionNFO(videoPath, libraryRoot string) string {
	dir := filepath.Dir(videoPath)
	stem := strings.TrimSuffix(filepath.Base(videoPath), filepath.Ext(videoPath))
	candidates := []string{stem + ".nfo"}
	if libraryRoot != "" && filepath.Clean(dir) != filepath.Clean(libraryRoot) {
		if folder := filepath.Base(dir); folder != "" && folder != "." && folder != stem {
			candidates = append(candidates, folder+".nfo")
		}
	}
	candidates = append(candidates, "movie.nfo")
	for _, name := range candidates {
		cand := filepath.Join(dir, name)
		if safeInsideRoot(cand, libraryRoot) {
			return cand
		}
	}
	return ""
}

// FindCompanionCover returns the first companion poster image next to videoPath
// that resolves inside libraryRoot, or "" when none exists.
func FindCompanionCover(videoPath, libraryRoot string) string {
	dir := filepath.Dir(videoPath)
	stem := strings.TrimSuffix(filepath.Base(videoPath), filepath.Ext(videoPath))
	exts := []string{".jpg", ".jpeg", ".png", ".webp"}
	bases := []string{stem + "-poster", stem, "poster", "cover", "folder"}
	for _, b := range bases {
		for _, ext := range exts {
			cand := filepath.Join(dir, b+ext)
			if safeInsideRoot(cand, libraryRoot) {
				return cand
			}
		}
	}
	return ""
}

func safeInsideRoot(candidate, root string) bool {
	info, err := os.Stat(candidate)
	if err != nil || info.IsDir() {
		return false
	}
	if root == "" {
		return true
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	realCand, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(realRoot, realCand)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

// IsNotExist reports whether err is os.ErrNotExist.
func IsNotExist(err error) bool { return errors.Is(err, os.ErrNotExist) }
