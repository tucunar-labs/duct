package project

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

type fakeEngine struct {
	queries []string
	execs   []string
	txCalls []string
	onQuery func(sql string) contract.Stream
}

func (f *fakeEngine) Name() string                                { return "fake" }
func (f *fakeEngine) Init(context.Context, contract.Config) error { return nil }
func (f *fakeEngine) Close() error                                { return nil }
func (f *fakeEngine) Exec(_ context.Context, sql string, _ ...any) error {
	f.execs = append(f.execs, sql)
	return nil
}
func (f *fakeEngine) ExecTx(_ context.Context, stmts ...string) error {
	f.execs = append(f.execs, stmts...)
	return nil
}
func (f *fakeEngine) Query(_ context.Context, sql string, _ ...any) (contract.Stream, error) {
	f.queries = append(f.queries, sql)
	if f.onQuery != nil {
		return f.onQuery(sql), nil
	}
	return emptyStream(), nil
}

type fakeTxEngine struct {
	fakeEngine
}

func (f *fakeTxEngine) InTx(ctx context.Context, _ contract.Stream, fn func(context.Context, contract.Tx) error) error {
	return fn(ctx, fakeTx{eng: f})
}

type fakeTx struct{ eng *fakeTxEngine }

func (t fakeTx) Exec(_ context.Context, sql string, _ ...any) error {
	t.eng.execs = append(t.eng.execs, sql)
	return nil
}
func (t fakeTx) Query(_ context.Context, sql string, _ ...any) (contract.Stream, error) {
	t.eng.txCalls = append(t.eng.txCalls, sql)
	if t.eng.onQuery != nil {
		return t.eng.onQuery(sql), nil
	}
	return emptyStream(), nil
}

type sliceStream struct {
	batch arrow.RecordBatch
	done  bool
}

func (s *sliceStream) Retain() {}
func (s *sliceStream) Release() {
	if s.batch != nil {
		s.batch.Release()
		s.batch = nil
	}
}
func (s *sliceStream) Schema() *arrow.Schema          { return s.batch.Schema() }
func (s *sliceStream) Err() error                     { return nil }
func (s *sliceStream) Record() arrow.RecordBatch      { return s.batch }
func (s *sliceStream) RecordBatch() arrow.RecordBatch { return s.batch }
func (s *sliceStream) Next() bool {
	if s.done || s.batch == nil {
		return false
	}
	s.done = true
	return true
}

func emptyStream() contract.Stream { return &sliceStream{} }

func rewriteStream(rows [][2]int64) contract.Stream {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "schema_name", Type: arrow.BinaryTypes.String},
		{Name: "table_name", Type: arrow.BinaryTypes.String},
		{Name: "files_processed", Type: arrow.PrimitiveTypes.Int64},
		{Name: "files_created", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	mem := memory.DefaultAllocator
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.StringBuilder).Append("main")
		b.Field(1).(*array.StringBuilder).Append("t")
		b.Field(2).(*array.Int64Builder).Append(r[0])
		b.Field(3).(*array.Int64Builder).Append(r[1])
	}
	return &sliceStream{batch: b.NewRecordBatch()}
}

func TestGCValidation(t *testing.T) {
	p := &Project{Root: t.TempDir(), Config: Config{Catalog: "postgres://u@h/db", Audit: AuditSettings{Retention: int64(0)}}}
	for _, bad := range []float64{-0.01, 1.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		eng := &fakeTxEngine{}
		if _, err := p.GC(context.Background(), eng, GCOptions{DeleteThreshold: &bad}); err == nil {
			t.Errorf("threshold %v: expected error", bad)
		}
		if len(eng.queries)+len(eng.txCalls)+len(eng.execs) != 0 {
			t.Errorf("threshold %v: engine was touched on invalid input", bad)
		}
	}
	nonTx := &fakeEngine{}
	if _, err := p.GC(context.Background(), nonTx, GCOptions{}); err == nil || !strings.Contains(err.Error(), "Transactor") {
		t.Fatalf("non-Transactor engine: got %v", err)
	}
	if len(nonTx.queries)+len(nonTx.execs) != 0 {
		t.Errorf("non-Transactor engine was touched")
	}
}

func TestGCOptionsOrderAndRewriteStats(t *testing.T) {
	p := &Project{Root: t.TempDir(), Config: Config{Catalog: "postgres://u@h/db", Audit: AuditSettings{Retention: int64(0)}}}
	zero := 0.0
	for _, tc := range []struct {
		name       string
		threshold  *float64
		rows       [][2]int64
		wantSQL    string
		wantDetail string
	}{
		{
			name:       "default",
			threshold:  nil,
			rows:       nil,
			wantSQL:    "CALL ducklake_rewrite_data_files('lake', delete_threshold => 0.95)",
			wantDetail: "0 -> 0 files (threshold 0.95)",
		},
		{
			name:       "zero_aggregates_rows",
			threshold:  &zero,
			rows:       [][2]int64{{2, 1}, {1, 1}},
			wantSQL:    "CALL ducklake_rewrite_data_files('lake', delete_threshold => 0)",
			wantDetail: "3 -> 2 files (threshold 0)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng := &fakeTxEngine{}
			eng.onQuery = func(sql string) contract.Stream {
				if strings.HasPrefix(sql, "CALL ducklake_rewrite_data_files") {
					return rewriteStream(tc.rows)
				}
				return emptyStream()
			}
			steps, err := p.GC(context.Background(), eng, GCOptions{DeleteThreshold: tc.threshold})
			if err != nil {
				t.Fatalf("GC: %v", err)
			}
			var names []string
			for _, s := range steps {
				names = append(names, s.Name)
			}
			wantOrder := []string{
				"flush inlined data",
				"rewrite data files",
				"merge adjacent files",
				"expire snapshots",
				"cleanup old files",
				"delete orphaned files",
				"wal checkpoint",
			}
			if !slices.Equal(names, wantOrder) {
				t.Errorf("steps = %v, want %v", names, wantOrder)
			}
			if !slices.Equal(eng.txCalls, []string{tc.wantSQL}) {
				t.Errorf("txCalls = %v, want [%s]", eng.txCalls, tc.wantSQL)
			}
			if steps[1].Detail != tc.wantDetail {
				t.Errorf("rewrite detail = %q, want %q", steps[1].Detail, tc.wantDetail)
			}
		})
	}
}
