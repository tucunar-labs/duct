package alerts

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	contract "github.com/alonsoburon/duct/core/contract/v1"
	"github.com/alonsoburon/duct/core/ingest"
	"github.com/alonsoburon/duct/core/txretry"
)

// AlertsTable is the Bronze table with one row per transition.
const AlertsTable = "bronze.duct_alerts"

const alertsDDL = `CREATE TABLE IF NOT EXISTS ` + AlertsTable + ` (
	occurred_at TIMESTAMPTZ, rule VARCHAR, alert_key VARCHAR, state VARCHAR, severity VARCHAR,
	message VARCHAR, labels VARCHAR, firing_since TIMESTAMPTZ,
	channels VARCHAR, delivered BOOLEAN)`

// Entry is what is recorded for one transition.
type Entry struct {
	Transition Transition
	Severity   string
	Channels   string // delivery summary
	Delivered  bool
}

// Store records transitions in bronze.duct_alerts and keeps the firing set
// in duct.duct_alert_state (so a restart neither forgets nor repeats them; see coord.go).
type Store struct{ Eng contract.Engine }

// Init creates the Bronze table (and schema) if needed.
func (s Store) Init(ctx context.Context) error {
	if err := ingest.EnsureSchema(ctx, s.Eng, "bronze"); err != nil {
		return err
	}
	return txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
		return s.Eng.Exec(ctx, alertsDDL)
	})
}

func lit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Record writes the Bronze rows. The firing set (duct.duct_alert_state) is
// kept by Coord as each transition is claimed, not here.
func (s Store) Record(ctx context.Context, es []Entry) error {
	for _, e := range es {
		t := e.Transition
		labels, _ := json.Marshal(t.Row)
		err := txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
			return s.Eng.Exec(ctx, "INSERT INTO "+AlertsTable+" VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
				t.At.UTC(), t.Rule, t.Key, string(t.State), e.Severity, t.Message, string(labels),
				t.Since.UTC(), e.Channels, e.Delivered)
		})
		if err != nil {
			return fmt.Errorf("record alert: %w", err)
		}
	}
	return nil
}

// Firing returns the persisted firing alerts, grouped by rule.
func (s Store) Firing(ctx context.Context) (map[string][]Firing, error) {
	st, err := s.Eng.Query(ctx, "SELECT rule, alert_key, labels, CAST(epoch_us(CAST(firing_since AS TIMESTAMP)) AS BIGINT), "+
		"COALESCE(CAST(notified_at_us AS VARCHAR), ''), COALESCE(CAST(clearing_since_us AS VARCHAR), '') FROM duct.duct_alert_state")
	if err != nil {
		return nil, fmt.Errorf("read alert state (run `duct migrate`): %w", err)
	}
	defer st.Release()
	out := map[string][]Firing{}
	for st.Next() {
		rec := st.RecordBatch()
		for i := range int(rec.NumRows()) {
			rule, key := strings.Clone(rec.Column(0).ValueStr(i)), strings.Clone(rec.Column(1).ValueStr(i))
			row := map[string]string{}
			_ = json.Unmarshal([]byte(rec.Column(2).ValueStr(i)), &row)
			var micros int64
			if _, err := fmt.Sscan(rec.Column(3).ValueStr(i), &micros); err != nil {
				return nil, err
			}
			out[rule] = append(out[rule], Firing{
				Key:           key,
				Since:         time.UnixMicro(micros).UTC(),
				Row:           row,
				NotifiedAt:    microTime(strings.Clone(rec.Column(4).ValueStr(i))),
				ClearingSince: microTime(strings.Clone(rec.Column(5).ValueStr(i))),
			})
		}
	}
	return out, st.Err()
}

// Pending returns the persisted FOR waiting clocks, grouped by rule and key.
func (s Store) Pending(ctx context.Context) (map[string]map[string]time.Time, error) {
	st, err := s.Eng.Query(ctx, "SELECT rule, alert_key, CAST(since_us AS VARCHAR) FROM duct.duct_alert_pending")
	if err != nil {
		return nil, fmt.Errorf("read alert pending state (run `duct migrate`): %w", err)
	}
	defer st.Release()
	out := map[string]map[string]time.Time{}
	for st.Next() {
		rec := st.RecordBatch()
		for i := range int(rec.NumRows()) {
			rule, key := strings.Clone(rec.Column(0).ValueStr(i)), strings.Clone(rec.Column(1).ValueStr(i))
			since := microTime(strings.Clone(rec.Column(2).ValueStr(i)))
			if since.IsZero() {
				continue
			}
			if out[rule] == nil {
				out[rule] = map[string]time.Time{}
			}
			out[rule][key] = since
		}
	}
	return out, st.Err()
}

// SetPending persists the start of a FOR waiting clock for (rule, key).
func (s Store) SetPending(ctx context.Context, rule, key string, since time.Time) error {
	return txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
		return s.Eng.ExecTx(ctx,
			fmt.Sprintf("DELETE FROM duct.duct_alert_pending WHERE rule = %s AND alert_key = %s", lit(rule), lit(key)),
			fmt.Sprintf("INSERT INTO duct.duct_alert_pending (rule, alert_key, since_us) VALUES (%s, %s, %s)", lit(rule), lit(key), ts(since)),
		)
	})
}

// ClearPending removes the persisted FOR waiting clock for (rule, key).
func (s Store) ClearPending(ctx context.Context, rule, key string) error {
	return txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
		return s.Eng.Exec(ctx, fmt.Sprintf("DELETE FROM duct.duct_alert_pending WHERE rule = %s AND alert_key = %s", lit(rule), lit(key)))
	})
}

// SetClearing persists (or clears, when since is zero) the RESOLVE_FOR waiting
// clock for a firing alert.
func (s Store) SetClearing(ctx context.Context, rule, key string, since time.Time) error {
	val := "NULL"
	if !since.IsZero() {
		val = ts(since)
	}
	return txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
		return s.Eng.Exec(ctx, fmt.Sprintf(
			"UPDATE duct.duct_alert_state SET clearing_since_us = %s WHERE rule = %s AND alert_key = %s",
			val, lit(rule), lit(key)))
	})
}

// Forget drops the persisted alerts and pending clocks of a rule that no longer exists.
func (s Store) Forget(ctx context.Context, rule string) error {
	return txretry.Do(ctx, txretry.Default, func(ctx context.Context) error {
		return s.Eng.ExecTx(ctx,
			"DELETE FROM duct.duct_alert_state WHERE rule = "+lit(rule),
			"DELETE FROM duct.duct_alert_pending WHERE rule = "+lit(rule),
		)
	})
}
