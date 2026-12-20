package storage

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// LibraryKey carries only the field needed to merge a filtered result across devices.
type LibraryKey struct {
	ID    identity.MediaID `json:"id"`
	Value string           `json:"value,omitempty"`
}

// LibraryKeys returns a bounded batch of matching IDs, omitting unrequested metadata.
func (s *Store) LibraryKeys(ctx context.Context, f WorkFilter, field string, after identity.MediaID) ([]LibraryKey, error) {
	value := `''`
	switch field {
	case "name":
		value = `substr(COALESCE(NULLIF(trim(w.title),''),w.code),1,512)`
	case "year":
		value = `CASE WHEN trim(w.release_date) GLOB '[1-9][0-9][0-9][0-9]*' THEN substr(trim(w.release_date),1,4) ELSE '' END`
	}
	where, args := buildWorkFilterWhere(f)
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT w.media_id, `+value+` FROM works w WHERE `+strings.Join(where, " AND ")+` AND w.media_id > ? ORDER BY w.media_id LIMIT 1000`, append(args, string(after))...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []LibraryKey
	for rows.Next() {
		var k LibraryKey
		if err := rows.Scan(&k.ID, &k.Value); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

// LibraryFacets lists names attached to matching works, excluding unused and out-of-scope entities.
func (s *Store) LibraryFacets(ctx context.Context, libs []identity.LibraryID, kind, search string) ([]EntitySummary, error) {
	var join, id string
	switch kind {
	case EntityStudio:
		join, id = `JOIN studios e ON e.studio_id=w.studio_id`, "e.studio_id"
	case EntitySeries:
		join, id = `JOIN series e ON e.series_id=w.series_id`, "e.series_id"
	case EntityPerformer:
		join, id = `JOIN work_performers p ON p.media_id=w.media_id JOIN performers e ON e.performer_id=p.performer_id`, "e.performer_id"
	case EntityTag:
		join, id = `JOIN work_tags t ON t.media_id=w.media_id JOIN tags e ON e.tag_id=t.tag_id`, "e.tag_id"
	default:
		return nil, fmt.Errorf("storage: invalid library facet")
	}
	where, args := buildWorkFilterWhere(WorkFilter{LibraryIDs: libs, HasFilesOnly: true})
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT `+id+`,e.name FROM works w `+join+` WHERE `+strings.Join(where, " AND ")+` AND instr(lower(e.name),lower(?))>0 ORDER BY e.name COLLATE NOCASE,1 LIMIT 100`, append(args, strings.TrimSpace(search))...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []EntitySummary
	for rows.Next() {
		var item EntitySummary
		if err := rows.Scan(&item.ID, &item.Name); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// libraryWindow ranks only lightweight keys, with deterministic ties and unknown years last in either direction.
func (s *Store) libraryWindow(ctx context.Context, cte string, args []any, q CatalogQuery, offset, size int) ([]identity.MediaID, int, error) {
	rows, err := s.catalogDB.QueryContext(ctx, cte+` SELECT media_id,code,updated_at FROM agg ORDER BY media_id`, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	type candidate struct {
		id      identity.MediaID
		key     string
		updated int64
	}
	var items []candidate
	for rows.Next() {
		var it candidate
		var code string
		if err := rows.Scan(&it.id, &code, &it.updated); err != nil {
			return nil, 0, err
		}
		value, ok := q.Keys[it.id]
		if q.RequireMatch && !ok {
			continue
		}
		if q.Sort == "name" && value == "" {
			value = code
		}
		it.key = strings.ToLower(value)
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if q.Sort == "random" {
		rng := rand.New(rand.NewPCG(q.Seed, 0))
		rng.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
		if q.Descending {
			slices.Reverse(items)
		}
	} else {
		slices.SortFunc(items, func(a, b candidate) int {
			order := cmp.Compare(a.updated, b.updated)
			if q.Sort == "year" || q.Sort == "name" {
				if (a.key == "") != (b.key == "") {
					if a.key == "" {
						return 1
					}
					return -1
				}
				order = cmp.Compare(a.key, b.key)
			}
			if order == 0 {
				order = cmp.Compare(a.id, b.id)
			}
			if q.Descending || q.Sort == "" {
				return -order
			}
			return order
		})
	}
	total := len(items)
	if offset < 0 || offset >= total {
		return nil, total, nil
	}
	ids := make([]identity.MediaID, 0, size)
	for _, it := range items[offset:min(offset+size, total)] {
		ids = append(ids, it.id)
	}
	return ids, total, nil
}
