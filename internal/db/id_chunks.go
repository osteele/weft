package db

// idBatchSize bounds one `id IN (?, ...)` list. SQLite caps bound parameters
// per statement (32766 by default), and the driver's cost to bind a list grows
// faster than its length, so a single list covering every row of a large job
// table is both slow and, past the cap, an outright failure. Callers that
// read rows for an arbitrary set of ids walk it in batches of this size.
const idBatchSize = 500

// forEachIDBatch calls fn with consecutive batches of at most idBatchSize ids.
// It stops at the first error.
func forEachIDBatch(ids []any, fn func(batch []any) error) error {
	for first := 0; first < len(ids); first += idBatchSize {
		last := min(first+idBatchSize, len(ids))
		if err := fn(ids[first:last]); err != nil {
			return err
		}
	}
	return nil
}
