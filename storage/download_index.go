package storage

import "context"

// IndexedDownloads finds local tasks whose published files can still be opened or exported.
// Returns: task IDs only. The host resolves file IDs and rechecks the path on use.
func (s *Store) IndexedDownloads(ctx context.Context) (map[string]bool, error) {
	rows, err := s.mediaDB.QueryContext(ctx, `SELECT DISTINCT d.task FROM download_files d
 JOIN download_tasks t ON t.id=d.task JOIN media_files f ON f.file_id=d.file_id AND f.library_id=t.library
 WHERE t.state IN ('completed','seeding') AND f.available=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]bool{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		result[id] = true
	}
	return result, rows.Err()
}
