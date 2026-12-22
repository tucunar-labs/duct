package stream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Metadata columns added to every landed row. Payload fields with these names
// (and any starting with "_kafka_") are dropped.
const (
	ColPartition = "_kafka_partition"
	ColOffset    = "_kafka_offset"
	ColTimestamp = "_kafka_ts"
	ColKey       = "_kafka_key"
	ColIngested  = "_ingested_at" // now() of the landing transaction
)

// Reject reasons reported in metrics.
const (
	RejectInvalidJSON  = "invalid_json"
	RejectTypeMismatch = "type_mismatch"
)

// Reject is a message diverted to <target>_rejects.
type Reject struct {
	Rec    Record
	Err    string
	Reason string
}

// Decoded is a micro-batch ready to land.
type Decoded struct {
	// Rec holds the valid messages (nil if there are none): one column per
	// JSON field (first-appearance order) then the metadata columns. The
	// caller releases it.
	Rec arrow.RecordBatch
	// JSONCols are the columns holding nested objects/arrays as JSON text;
	// the landing SQL casts them to JSON.
	JSONCols map[string]bool
	Rejects  []Reject
}

type kind int

const (
	kNull kind = iota
	kBool
	kInt
	kFloat
	kTime
	kString
	kJSON
)

func merge(a, b kind) kind {
	switch {
	case a == b, b == kNull:
		return a
	case a == kNull:
		return b
	case (a == kInt && b == kFloat) || (a == kFloat && b == kInt):
		return kFloat
	}
	return kString // anything else is kept as its JSON/text form
}

func kindOf(v any) kind {
	switch x := v.(type) {
	case nil:
		return kNull
	case bool:
		return kBool
	case json.Number:
		if _, err := x.Int64(); err == nil {
			return kInt
		}
		return kFloat
	case string:
		if isTimestamp(x) {
			return kTime
		}
		return kString
	}
	return kJSON
}

func isTimestamp(s string) bool {
	if len(s) < 20 || s[4] != '-' || s[10] != 'T' {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, s)
	return err == nil
}

// text is the string form of v for columns whose kind ended up as kString.
func text(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case json.Number:
		return x.String()
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// jsonText encodes any JSON value as valid JSON text for JSON-typed columns
// (so a JSON string like "hello" becomes "\"hello\"" instead of bare hello).
func jsonText(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return text(v)
	}
	return string(b)
}

func jsonTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "bool"
	case json.Number:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}

func baseDuckDBType(t string) string {
	u := strings.ToUpper(strings.TrimSpace(t))
	if i := strings.IndexByte(u, '('); i >= 0 {
		u = strings.TrimSpace(u[:i])
	}
	return u
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := range 36 {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// targetKind maps an existing DuckDB column type to the Arrow kind used when
// staging compatible JSON values. ok is false for types left to normal inference.
func targetKind(colType string) (kind, bool) {
	switch baseDuckDBType(colType) {
	case "BOOLEAN", "BOOL", "LOGICAL":
		return kBool, true
	case "TINYINT", "INT1", "SMALLINT", "INT2", "SHORT", "INTEGER", "INT4", "INT", "SIGNED",
		"BIGINT", "INT8", "LONG", "UTINYINT", "USMALLINT", "UINTEGER":
		return kInt, true
	case "UBIGINT", "HUGEINT", "INT128", "UHUGEINT", "UINT128", "DECIMAL", "NUMERIC", "DATE", "UUID",
		"VARCHAR", "TEXT", "STRING", "CHAR", "BPCHAR", "NVARCHAR":
		return kString, true
	case "FLOAT", "FLOAT4", "REAL", "DOUBLE", "FLOAT8":
		return kFloat, true
	case "TIMESTAMP", "DATETIME", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE",
		"TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_TZ":
		return kTime, true
	case "JSON":
		return kJSON, true
	}
	return kNull, false
}

func checkTargetType(col string, v any, colType string) error {
	base := baseDuckDBType(colType)
	mismatch := func() error {
		return fmt.Errorf("incompatible type for column %q: got %s, target is %s", col, jsonTypeName(v), colType)
	}
	checkIntRange := func(lo, hi int64) error {
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		iv, err := n.Int64()
		if err != nil {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
		if iv < lo || iv > hi {
			return fmt.Errorf("incompatible type for column %q: integer %d out of range for %s", col, iv, colType)
		}
		return nil
	}
	checkUintRange := func(hi uint64) error {
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		uv, err := strconv.ParseUint(n.String(), 10, 64)
		if err != nil {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
		if uv > hi {
			return fmt.Errorf("incompatible type for column %q: integer %d out of range for %s", col, uv, colType)
		}
		return nil
	}
	switch base {
	case "BOOLEAN", "BOOL", "LOGICAL":
		if _, ok := v.(bool); !ok {
			return mismatch()
		}
	case "TINYINT", "INT1":
		return checkIntRange(math.MinInt8, math.MaxInt8)
	case "SMALLINT", "INT2", "SHORT":
		return checkIntRange(math.MinInt16, math.MaxInt16)
	case "INTEGER", "INT4", "INT", "SIGNED":
		return checkIntRange(math.MinInt32, math.MaxInt32)
	case "BIGINT", "INT8", "LONG":
		return checkIntRange(math.MinInt64, math.MaxInt64)
	case "UTINYINT":
		return checkUintRange(math.MaxUint8)
	case "USMALLINT":
		return checkUintRange(math.MaxUint16)
	case "UINTEGER":
		return checkUintRange(math.MaxUint32)
	case "UBIGINT":
		return checkUintRange(math.MaxUint64)
	case "HUGEINT", "INT128":
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		if !allDigits(strings.TrimPrefix(n.String(), "-")) {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
	case "UHUGEINT", "UINT128":
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		if !allDigits(n.String()) {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
	case "FLOAT", "FLOAT4", "REAL":
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		f, err := strconv.ParseFloat(n.String(), 32)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
	case "DOUBLE", "FLOAT8":
		n, ok := v.(json.Number)
		if !ok {
			return mismatch()
		}
		f, err := n.Float64()
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return fmt.Errorf("incompatible type for column %q: %s is not a valid %s", col, n.String(), colType)
		}
	case "DECIMAL", "NUMERIC":
		if _, ok := v.(json.Number); !ok {
			return mismatch()
		}
	case "DATE":
		s, ok := v.(string)
		if !ok {
			return mismatch()
		}
		if len(s) != 10 {
			return fmt.Errorf("incompatible type for column %q: %q is not a valid DATE", col, s)
		}
		if _, err := time.Parse("2006-01-02", s); err != nil {
			return fmt.Errorf("incompatible type for column %q: %q is not a valid DATE", col, s)
		}
	case "TIMESTAMP", "DATETIME", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE",
		"TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_TZ":
		s, ok := v.(string)
		if !ok {
			return mismatch()
		}
		if !isTimestamp(s) {
			return fmt.Errorf("incompatible type for column %q: %q is not a valid %s", col, s, colType)
		}
	case "UUID":
		s, ok := v.(string)
		if !ok {
			return mismatch()
		}
		if !isUUID(s) {
			return fmt.Errorf("incompatible type for column %q: %q is not a valid UUID", col, s)
		}
	case "JSON", "VARCHAR", "TEXT", "STRING", "CHAR", "BPCHAR", "NVARCHAR":
		// Any valid JSON value can be encoded into JSON or VARCHAR.
	}
	return nil
}

func reserved(name string) bool {
	return name == ColIngested || strings.HasPrefix(name, "_kafka_")
}

// decodeObject parses one JSON object keeping the key order of the message.
func decodeObject(b []byte) ([]string, map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	t, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if d, ok := t.(json.Delim); !ok || d != '{' {
		return nil, nil, errors.New("message is not a JSON object")
	}
	var keys []string
	vals := map[string]any{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		k, _ := kt.(string)
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, nil, err
		}
		if _, dup := vals[k]; !dup {
			keys = append(keys, k)
		}
		vals[k] = v
	}
	if _, err := dec.Token(); err != nil { // closing brace
		return nil, nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, nil, errors.New("trailing data after the JSON object")
	}
	return keys, vals, nil
}

type row struct {
	rec  Record
	keys []string
	vals map[string]any
}

// Decode turns messages into one Arrow batch. Column types are inferred over
// the whole batch: bool, int64, float64 (ints and floats mix into float64),
// timestamp (every string is RFC 3339), string; nested values are JSON text;
// any other mix falls back to text. A field that is null in every message
// of the batch gets no column. Invalid messages become Rejects.
func Decode(recs []Record, mem memory.Allocator) (*Decoded, error) {
	return DecodeForTable(recs, nil, mem)
}

// DecodeForTable behaves like Decode, and when targetTypes (lower-case column
// name -> DuckDB column_type) is non-empty, validates every non-null field
// against existing table columns so incompatible rows become Rejects with
// Reason RejectTypeMismatch instead of poisoning the whole batch.
func DecodeForTable(recs []Record, targetTypes map[string]string, mem memory.Allocator) (*Decoded, error) {
	if mem == nil {
		mem = memory.DefaultAllocator
	}
	out := &Decoded{JSONCols: map[string]bool{}}
	var rows []row
	var order []string
	kinds := map[string]kind{}
	for _, r := range recs {
		if len(bytes.TrimSpace(r.Value)) == 0 {
			out.Rejects = append(out.Rejects, Reject{Rec: r, Err: "empty message", Reason: RejectInvalidJSON})
			continue
		}
		keys, vals, err := decodeObject(r.Value)
		if err != nil {
			out.Rejects = append(out.Rejects, Reject{Rec: r, Err: err.Error(), Reason: RejectInvalidJSON})
			continue
		}
		if len(targetTypes) > 0 {
			var typeErr error
			for _, k := range keys {
				if reserved(k) || vals[k] == nil {
					continue
				}
				if ct, ok := targetTypes[strings.ToLower(k)]; ok {
					if err := checkTargetType(k, vals[k], ct); err != nil {
						typeErr = err
						break
					}
				}
			}
			if typeErr != nil {
				out.Rejects = append(out.Rejects, Reject{Rec: r, Err: typeErr.Error(), Reason: RejectTypeMismatch})
				continue
			}
		}
		rows = append(rows, row{r, keys, vals})
		for _, k := range keys {
			if reserved(k) {
				continue
			}
			if _, seen := kinds[k]; !seen {
				order = append(order, k)
			}
			if len(targetTypes) > 0 {
				if ct, ok := targetTypes[strings.ToLower(k)]; ok {
					if vals[k] == nil {
						continue
					}
					if tk, mapped := targetKind(ct); mapped {
						kinds[k] = tk
						continue
					}
				}
			}
			kinds[k] = merge(kinds[k], kindOf(vals[k]))
		}
	}
	if len(rows) == 0 {
		return out, nil
	}

	var cols []string
	fields := make([]arrow.Field, 0, len(order)+4)
	for _, k := range order {
		var dt arrow.DataType
		switch kinds[k] {
		case kNull:
			continue
		case kBool:
			dt = arrow.FixedWidthTypes.Boolean
		case kInt:
			dt = arrow.PrimitiveTypes.Int64
		case kFloat:
			dt = arrow.PrimitiveTypes.Float64
		case kTime:
			dt = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
		case kString:
			dt = arrow.BinaryTypes.String
		case kJSON:
			dt = arrow.BinaryTypes.String
			out.JSONCols[k] = true
		}
		cols = append(cols, k)
		fields = append(fields, arrow.Field{Name: k, Type: dt, Nullable: true})
	}
	ts := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	fields = append(fields,
		arrow.Field{Name: ColPartition, Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: ColOffset, Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: ColTimestamp, Type: ts},
		arrow.Field{Name: ColKey, Type: arrow.BinaryTypes.String, Nullable: true})

	rb := array.NewRecordBuilder(mem, arrow.NewSchema(fields, nil))
	defer rb.Release()
	for _, r := range rows {
		for i, k := range cols {
			if err := appendValue(rb.Field(i), kinds[k], r.vals[k]); err != nil {
				return nil, fmt.Errorf("offset %d field %q: %w", r.rec.Offset, k, err)
			}
		}
		n := len(cols)
		rb.Field(n).(*array.Int32Builder).Append(r.rec.Partition)
		rb.Field(n + 1).(*array.Int64Builder).Append(r.rec.Offset)
		rb.Field(n + 2).(*array.TimestampBuilder).Append(arrow.Timestamp(r.rec.Timestamp.UnixMicro()))
		kb := rb.Field(n + 3).(*array.StringBuilder)
		if r.rec.Key == nil {
			kb.AppendNull()
		} else {
			kb.Append(string(r.rec.Key))
		}
	}
	out.Rec = rb.NewRecordBatch()
	return out, nil
}

func appendValue(b array.Builder, k kind, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	switch k {
	case kBool:
		b.(*array.BooleanBuilder).Append(v.(bool))
	case kInt:
		n, err := v.(json.Number).Int64()
		if err != nil {
			return err
		}
		b.(*array.Int64Builder).Append(n)
	case kFloat:
		f, err := v.(json.Number).Float64()
		if err != nil {
			return err
		}
		b.(*array.Float64Builder).Append(f)
	case kTime:
		t, err := time.Parse(time.RFC3339Nano, v.(string))
		if err != nil {
			return err
		}
		b.(*array.TimestampBuilder).Append(arrow.Timestamp(t.UnixMicro()))
	case kJSON:
		b.(*array.StringBuilder).Append(jsonText(v))
	default: // kString
		b.(*array.StringBuilder).Append(text(v))
	}
	return nil
}
