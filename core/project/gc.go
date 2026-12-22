package project

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

// GCOptions tunes GC. The zero value uses the defaults.
type GCOptions struct {
	// KeepSnapshots is how long snapshots stay available for time travel
	// (default 7 days).
	KeepSnapshots time.Duration
	// DeleteThreshold is the fraction of deleted rows (0..1) above which a data
	// file is rewritten by ducklake_rewrite_data_files. Nil uses
	// DefaultDeleteThreshold (0.95, DuckLake's default).
	DeleteThreshold *float64
}

// GCStep is the outcome of one maintenance step.
type GCStep struct {
	Name   string
	Detail string
}

const (
	// DefaultKeepSnapshots is the retention of GCOptions.KeepSnapshots.
	DefaultKeepSnapshots = 7 * 24 * time.Hour
	// DefaultDeleteThreshold is the default of GCOptions.DeleteThreshold,
	// matching DuckLake's own default for ducklake_rewrite_data_files.
	DefaultDeleteThreshold = 0.95
)

// GC runs maintenance over the lake: flush inlined data to Parquet, rewrite
// data files with deleted rows, merge adjacent small files, expire old
// snapshots, delete files no snapshot references, and checkpoint the SQLite
// catalog WAL (ADR 0001). The engine must be unlocked and implement
// contract.Transactor; steps run in this order and stop at the first error.
func (p *Project) GC(ctx context.Context, eng contract.Engine, opts GCOptions) ([]GCStep, error) {
	keep := opts.KeepSnapshots
	if keep <= 0 {
		keep = DefaultKeepSnapshots
	}
	threshold := DefaultDeleteThreshold
	if opts.DeleteThreshold != nil {
		threshold = *opts.DeleteThreshold
		if math.IsNaN(threshold) || math.IsInf(threshold, 0) || threshold < 0 || threshold > 1 {
			return nil, fmt.Errorf("delete threshold must be between 0 and 1, got %v", threshold)
		}
	}
	tr, ok := eng.(contract.Transactor)
	if !ok {
		return nil, errors.New("engine does not implement contract.Transactor")
	}
	cutoff := fmt.Sprintf("now() - INTERVAL '%d seconds'", int64(keep.Seconds()))
	postCalls := []struct{ name, sql string }{
		{"merge adjacent files", "CALL ducklake_merge_adjacent_files('lake')"},
		{"expire snapshots", "CALL ducklake_expire_snapshots('lake', older_than => " + cutoff + ")"},
		{"cleanup old files", "CALL ducklake_cleanup_old_files('lake', older_than => " + cutoff + ")"},
		{"delete orphaned files", "CALL ducklake_delete_orphaned_files('lake', older_than => " + cutoff + ")"},
	}
	var steps []GCStep
	// The audit log of the state database ([audit] retention; 0 keeps it). The
	// exported copy in the lake (bronze.duct_audit_log) is not pruned.
	if ret, err := p.Config.Audit.RetentionDuration(); err == nil && ret > 0 {
		n, err := PruneAudit(ctx, eng, time.Now().Add(-ret), 0)
		if err != nil && !strings.Contains(err.Error(), "does not exist") { // project not migrated yet
			return steps, fmt.Errorf("prune audit: %w", err)
		}
		steps = append(steps, GCStep{"prune audit", fmt.Sprintf("%d rows older than %s", n, ret)})
	}
	// Finished job runs ([jobs] history_retention; unset keeps them).
	if ret, err := p.Config.Jobs.RetentionDuration(); err == nil && ret > 0 {
		n, err := PruneJobsHistory(ctx, eng, time.Now().Add(-ret))
		if err != nil && !strings.Contains(err.Error(), "does not exist") {
			return steps, fmt.Errorf("prune jobs history: %w", err)
		}
		steps = append(steps, GCStep{"prune jobs history", fmt.Sprintf("%d runs older than %s", n, ret)})
	}
	n, err := countRows(ctx, eng, "CALL ducklake_flush_inlined_data('lake')")
	if err != nil {
		return steps, fmt.Errorf("flush inlined data: %w", err)
	}
	steps = append(steps, GCStep{"flush inlined data", fmt.Sprintf("%d rows", n)})
	detail, err := rewriteDataFiles(ctx, tr, threshold)
	if err != nil {
		return steps, fmt.Errorf("rewrite data files: %w", err)
	}
	steps = append(steps, GCStep{"rewrite data files", detail})
	for _, c := range postCalls {
		n, err := countRows(ctx, eng, c.sql)
		if err != nil {
			return steps, fmt.Errorf("%s: %w", c.name, err)
		}
		steps = append(steps, GCStep{c.name, fmt.Sprintf("%d rows", n)})
	}
	if p.CatalogIsPostgres() {
		return append(steps, GCStep{"wal checkpoint", "n/a (Postgres catalog)"}), nil
	}
	detail, err = p.checkpointWAL(ctx, eng)
	if err != nil {
		return steps, fmt.Errorf("wal checkpoint: %w", err)
	}
	return append(steps, GCStep{"wal checkpoint", detail}), nil
}

// rewriteDataFiles calls ducklake_rewrite_data_files inside a transaction:
// DuckLake (DuckDB 1.5.6) fails in autocommit when any file matches
// delete_threshold ("Scanning a DuckLake table after the transaction has ended
// - this use case is not yet supported").
func rewriteDataFiles(ctx context.Context, tr contract.Transactor, threshold float64) (string, error) {
	threshStr := strconv.FormatFloat(threshold, 'f', -1, 64)
	sql := "CALL ducklake_rewrite_data_files('lake', delete_threshold => " + threshStr + ")"
	var processed, created int64
	err := tr.InTx(ctx, nil, func(ctx context.Context, tx contract.Tx) error {
		st, err := tx.Query(ctx, sql)
		if err != nil {
			return err
		}
		defer st.Release()
		for st.Next() {
			rec := st.RecordBatch()
			procCol, createCol := -1, -1
			for i := range int(rec.NumCols()) {
				switch rec.ColumnName(i) {
				case "files_processed":
					procCol = i
				case "files_created":
					createCol = i
				}
			}
			for r := range int(rec.NumRows()) {
				if procCol >= 0 && !rec.Column(procCol).IsNull(r) {
					if v, err := strconv.ParseInt(rec.Column(procCol).ValueStr(r), 10, 64); err == nil {
						processed += v
					}
				}
				if createCol >= 0 && !rec.Column(createCol).IsNull(r) {
					if v, err := strconv.ParseInt(rec.Column(createCol).ValueStr(r), 10, 64); err == nil {
						created += v
					}
				}
			}
		}
		return st.Err()
	})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d -> %d files (threshold %s)", processed, created, threshStr), nil
}

// checkpointWAL runs PRAGMA wal_checkpoint(TRUNCATE) on the catalog through a
// temporary plain-SQLite attach (DuckLake's own attach exposes no PRAGMA).
func (p *Project) checkpointWAL(ctx context.Context, eng contract.Engine) (string, error) {
	const alias = "duct_gc_catalog"
	q := "ATTACH '" + strings.ReplaceAll(p.CatalogPath(), "'", "''") + "' AS " + alias + " (TYPE sqlite, BUSY_TIMEOUT 5000)"
	if err := eng.Exec(ctx, q); err != nil {
		return "", err
	}
	defer func() { _ = eng.Exec(ctx, "DETACH "+alias) }()
	st, err := eng.Query(ctx, "SELECT * FROM sqlite_query('"+alias+"', 'PRAGMA wal_checkpoint(TRUNCATE)')")
	if err != nil {
		return "", err
	}
	defer st.Release()
	if !st.Next() {
		return "", fmt.Errorf("no result (%v)", st.Err())
	}
	rec := st.RecordBatch()
	vals := make([]string, 0, rec.NumCols())
	for i := range int(rec.NumCols()) {
		vals = append(vals, rec.ColumnName(i)+"="+strings.Clone(rec.Column(i).ValueStr(0)))
	}
	if rec.NumCols() > 0 && rec.Column(0).ValueStr(0) != "0" {
		return strings.Join(vals, " "), fmt.Errorf("checkpoint blocked by another connection (%s)", strings.Join(vals, " "))
	}
	return strings.Join(vals, " "), nil
}

func countRows(ctx context.Context, eng contract.Engine, sql string) (int64, error) {
	st, err := eng.Query(ctx, sql)
	if err != nil {
		return 0, err
	}
	defer st.Release()
	var n int64
	for st.Next() {
		n += st.RecordBatch().NumRows()
	}
	return n, st.Err()
}
