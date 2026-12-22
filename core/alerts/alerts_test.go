package alerts

import (
	"strings"
	"sync"
	"testing"
	"time"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

const hotRule = `-- Temperatura alta por sensor.
-- EVERY 200ms
-- KEY sensor_id
-- SEVERITY critical
-- CHANNELS ntfy:incendios, webhook:ops, pagerduty:main
-- MESSAGE {sensor_id} marca {temp} C ({rule})
SELECT sensor_id, max(temp) AS temp FROM sensors
WHERE _kafka_ts > now() - INTERVAL 30 SECOND GROUP BY 1 HAVING max(temp) > 80;
`

func TestParseRule(t *testing.T) {
	r, err := ParseRule("hot", hotRule)
	if err != nil {
		t.Fatal(err)
	}
	if r.Every != 200*time.Millisecond || r.Key != "sensor_id" || r.Severity != "critical" || r.Message != "{sensor_id} marca {temp} C ({rule})" {
		t.Fatalf("rule = %+v", r)
	}
	want := []ChannelRef{{"ntfy", "incendios"}, {"webhook", "ops"}, {"pagerduty", "main"}}
	if len(r.Channels) != 3 || r.Channels[0] != want[0] || r.Channels[1] != want[1] || r.Channels[2] != want[2] {
		t.Fatalf("channels = %v", r.Channels)
	}
	if strings.HasSuffix(r.SQL, ";") || !strings.Contains(r.SQL, "FROM sensors") {
		t.Fatalf("sql = %q", r.SQL)
	}
}

func TestParseRuleDefaults(t *testing.T) {
	r, err := ParseRule("silent", "SELECT 'x' AS key WHERE false")
	if err != nil {
		t.Fatal(err)
	}
	if r.Every != DefaultEvery || r.Severity != DefaultSeverity || r.Message != "{rule} {key}" || len(r.Channels) != 0 || r.Key != "" {
		t.Fatalf("rule = %+v", r)
	}
	// An ordinary comment that starts with a capital word is not a directive.
	if _, err := ParseRule("c", "-- Every sensor must report\nSELECT 1 AS key"); err != nil {
		t.Fatal(err)
	}
}

func TestParseRuleErrors(t *testing.T) {
	for name, src := range map[string]string{
		"every":    "-- EVERY soon\nSELECT 1",
		"too fast": "-- EVERY 1ms\nSELECT 1",
		"twice":    "-- EVERY 1s\n-- EVERY 2s\nSELECT 1",
		"severity": "-- SEVERITY meh\nSELECT 1",
		"channel":  "-- CHANNELS ntfy:Bad-Name\nSELECT 1",
		"key":      "-- KEY a;b\nSELECT 1",
		"empty":    "-- KEY\nSELECT 1",
		"not sel":  "-- EVERY 1s\nDROP TABLE sensors",
		"multi":    "SELECT 1; DELETE FROM sensors",
	} {
		if _, err := ParseRule("r", src); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if _, err := ParseRule("Bad Name", "SELECT 1"); err == nil {
		t.Error("bad rule name accepted")
	}
}

func TestRender(t *testing.T) {
	got := Render("{a} y {b} {missing} {", map[string]string{"a": "1", "b": "dos"})
	if got != "1 y dos {missing} {" {
		t.Fatalf("got %q", got)
	}
}

func hits(keys ...string) []Hit {
	var out []Hit
	for _, k := range keys {
		out = append(out, Hit{Key: k, Row: map[string]string{"sensor_id": k, "temp": "90"}})
	}
	return out
}

func states(ts []Transition) string {
	var s []string
	for _, t := range ts {
		s = append(s, string(t.State)+":"+t.Key)
	}
	return strings.Join(s, ",")
}

func TestTrackerFiringDedupResolve(t *testing.T) {
	r, _ := ParseRule("hot", hotRule)
	tr := NewTracker(r, nil)
	t0 := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)

	if got := states(tr.Apply(t0, nil)); got != "" {
		t.Fatalf("nothing firing: %q", got)
	}
	ts := tr.Apply(t0, hits("a", "b"))
	if got := states(ts); got != "firing:a,firing:b" {
		t.Fatalf("first: %q", got)
	}
	if ts[0].Message != "a marca 90 C (hot)" {
		t.Fatalf("message = %q", ts[0].Message)
	}
	// Same keys again: deduplicated, no notification, however often.
	for i := 1; i <= 5; i++ {
		if got := states(tr.Apply(t0.Add(time.Duration(i)*time.Second), hits("a", "b"))); got != "" {
			t.Fatalf("dedup: %q", got)
		}
	}
	// "a" recovers, "c" starts.
	ts = tr.Apply(t0.Add(10*time.Second), hits("b", "c"))
	if got := states(ts); got != "firing:c,resolved:a" {
		t.Fatalf("mixed: %q", got)
	}
	if res := ts[1]; !res.Since.Equal(t0) || res.Message != "a marca 90 C (hot)" {
		t.Fatalf("resolved keeps what it had: %+v", res)
	}
	// Fires again after resolving: a new alert.
	tr.Apply(t0.Add(11*time.Second), nil)
	if got := states(tr.Apply(t0.Add(12*time.Second), hits("a"))); got != "firing:a" {
		t.Fatalf("refire: %q", got)
	}
	// Duplicate keys in one result count once.
	tr = NewTracker(r, nil)
	if got := states(tr.Apply(t0, hits("x", "x"))); got != "firing:x" {
		t.Fatalf("dup keys: %q", got)
	}
	if tr.Len() != 1 {
		t.Fatal("Len")
	}
}

func TestTrackerSeedDoesNotRenotify(t *testing.T) {
	r, _ := ParseRule("hot", hotRule)
	since := time.Date(2026, 10, 7, 11, 0, 0, 0, time.UTC)
	tr := NewTracker(r, []Firing{{Key: "a", Since: since, Row: map[string]string{"sensor_id": "a", "temp": "95"}}, {Key: "gone", Since: since}})
	ts := tr.Apply(time.Now(), hits("a"))
	if got := states(ts); got != "resolved:gone" {
		t.Fatalf("after restart: %q", got)
	}
}

func TestGlobalAlertHasEmptyKey(t *testing.T) {
	r, _ := ParseRule("down", "-- MESSAGE nada llega\nSELECT 1 WHERE true")
	tr := NewTracker(r, nil)
	ts := tr.Apply(time.Now(), []Hit{{Key: "", Row: map[string]string{}}})
	if len(ts) != 1 || ts[0].Key != "" || ts[0].State != contract.AlertFiring || ts[0].Message != "nada llega" {
		t.Fatalf("ts = %+v", ts)
	}
}

func TestResolveEnv(t *testing.T) {
	env := map[string]string{"TOK": "s3cret", "EMPTY": ""}
	get := func(k string) string { return env[k] }
	got, err := ResolveEnv(map[string]any{"topic": "t", "token_env": "TOK", "timeout": "5s"}, get)
	if err != nil || got["token"] != "s3cret" || got["topic"] != "t" || got["timeout"] != "5s" {
		t.Fatalf("got %v err %v", got, err)
	}
	if _, has := got["token_env"]; has {
		t.Fatal("the *_env key must not reach the module")
	}
	if _, err := ResolveEnv(map[string]any{"token_env": "EMPTY"}, get); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("unset var must fail: %v", err)
	}
	if _, err := ResolveEnv(map[string]any{"token_env": 3}, get); err == nil {
		t.Fatal("non-string *_env must fail")
	}
}

func TestSummaryHidesURLs(t *testing.T) {
	sum, ok := Summary([]Delivery{
		{Channel: "ntfy:a", Attempts: 1},
		{Channel: "webhook:ops", Attempts: 3, Err: errString(`webhook: Post "https://hooks.slack.com/services/T0/B0/XXXX": dial tcp: refused`)},
	})
	if ok || strings.Contains(sum, "hooks.slack.com") || !strings.Contains(sum, "ntfy:a: ok") || !strings.Contains(sum, "after 3 tries") {
		t.Fatalf("summary = %q ok=%v", sum, ok)
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func TestSerialKeepsOrderPerKey(t *testing.T) {
	var s serial
	var mu sync.Mutex
	var order []int
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		s.Do("k", func() {
			defer wg.Done()
			if i == 0 {
				time.Sleep(20 * time.Millisecond) // a slow first job must not be overtaken
			}
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
		})
	}
	wg.Wait()
	for i, v := range order {
		if v != i {
			t.Fatalf("order = %v", order)
		}
	}
}

func TestParseRuleHysteresisDirectives(t *testing.T) {
	r, err := ParseRule("r", "-- FOR 30s\n-- RESOLVE_FOR 2m\n-- REPEAT 1h\nSELECT 1 AS key")
	if err != nil || r.For != 30*time.Second || r.ResolveFor != 2*time.Minute || r.Repeat != time.Hour {
		t.Fatalf("rule = %+v err %v", r, err)
	}
	for name, src := range map[string]string{
		"for zero":      "-- FOR 0s\nSELECT 1",
		"for text":      "-- FOR soon\nSELECT 1",
		"resolve neg":   "-- RESOLVE_FOR -1s\nSELECT 1",
		"repeat fast":   "-- REPEAT 100ms\nSELECT 1",
		"repeat twice":  "-- REPEAT 1m\n-- REPEAT 2m\nSELECT 1",
		"for no value":  "-- FOR\nSELECT 1",
		"resolve alone": "-- RESOLVE_FOR\nSELECT 1",
	} {
		if _, err := ParseRule("r", src); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestTrackerForHoldsBackAndResetsOnABlip(t *testing.T) {
	r, _ := ParseRule("r", "-- FOR 30s\nSELECT 1 AS key")
	tr := NewTracker(r, nil)
	t0 := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	if got := states(tr.Apply(at(0), hits("a"))); got != "" {
		t.Fatalf("fired at once: %q", got)
	}
	tr.Apply(at(10), hits("a"))
	// The condition goes away at 20 s: the clock starts over.
	tr.Apply(at(20), nil)
	tr.Apply(at(25), hits("a"))
	if got := states(tr.Apply(at(50), hits("a"))); got != "" {
		t.Fatalf("fired 25 s after the restart: %q", got)
	}
	ts := tr.Apply(at(56), hits("a"))
	if got := states(ts); got != "firing:a" {
		t.Fatalf("after FOR: %q", got)
	}
	if !ts[0].Since.Equal(at(25)) {
		t.Errorf("since = %s, want the start of the condition (25 s)", ts[0].Since)
	}
	if tr.Len() != 1 {
		t.Error("Len")
	}
	// An alert that never fired resolves silently (nothing was announced).
	tr = NewTracker(r, nil)
	tr.Apply(at(0), hits("b"))
	if got := states(tr.Apply(at(5), nil)); got != "" {
		t.Fatalf("a pending alert produced %q", got)
	}
}

func TestTrackerResolveForRidesOutADip(t *testing.T) {
	r, _ := ParseRule("r", "-- RESOLVE_FOR 10s\nSELECT 1 AS key")
	tr := NewTracker(r, nil)
	t0 := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	if got := states(tr.Apply(at(0), hits("a"))); got != "firing:a" {
		t.Fatal(got)
	}
	if got := states(tr.Apply(at(5), nil)); got != "" {
		t.Fatalf("resolved after a 0 s dip: %q", got)
	}
	tr.Apply(at(8), hits("a")) // it came back: the dip is forgotten
	if got := states(tr.Apply(at(12), nil)); got != "" {
		t.Fatalf("a new dip resolved at once: %q", got)
	}
	if got := states(tr.Apply(at(23), nil)); got != "resolved:a" {
		t.Fatalf("after RESOLVE_FOR: %q", got)
	}
}

func TestTrackerRepeat(t *testing.T) {
	r, _ := ParseRule("r", "-- REPEAT 1h\nSELECT 1 AS key")
	tr := NewTracker(r, nil)
	t0 := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	if got := states(tr.Apply(t0, hits("a"))); got != "firing:a" {
		t.Fatal(got)
	}
	if got := states(tr.Apply(t0.Add(59*time.Minute), hits("a"))); got != "" {
		t.Fatalf("early reminder: %q", got)
	}
	ts := tr.Apply(t0.Add(61*time.Minute), hits("a"))
	if got := states(ts); got != "reminder:a" || !ts[0].Since.Equal(t0) {
		t.Fatalf("reminder: %q since %v", got, ts[0].Since)
	}
	// The next one is an hour after the reminder, not after the first alert.
	if got := states(tr.Apply(t0.Add(2*time.Hour), hits("a"))); got != "" {
		t.Fatalf("second reminder too soon: %q", got)
	}
	if got := states(tr.Apply(t0.Add(2*time.Hour+2*time.Minute), hits("a"))); got != "reminder:a" {
		t.Fatalf("second reminder: %q", got)
	}
	// Resolved still resolves; a restart-seeded alert waits a full period.
	if got := states(tr.Apply(t0.Add(3*time.Hour), nil)); got != "resolved:a" {
		t.Fatal(got)
	}
	tr = NewTracker(r, []Firing{{Key: "a", Since: t0}})
	if got := states(tr.Apply(t0.Add(5*time.Hour), hits("a"))); got != "" {
		t.Fatalf("seeded without NotifiedAt reminded at once: %q", got)
	}
	tr = NewTracker(r, []Firing{{Key: "a", Since: t0, NotifiedAt: t0}})
	if got := states(tr.Apply(t0.Add(5*time.Hour), hits("a"))); got != "reminder:a" {
		t.Fatalf("seeded with NotifiedAt: %q", got)
	}
}

func TestTrackerClockChangesAndSeeds(t *testing.T) {
	r, _ := ParseRule("r", "-- FOR 30s\n-- RESOLVE_FOR 20s\nSELECT 1 AS key")
	t0 := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }

	tr := NewTracker(r, nil)
	ts, d := tr.apply(at(0), hits("a"))
	if len(ts) != 0 || !d.PendingSet["a"].Equal(at(0)) || len(d.PendingCleared) != 0 {
		t.Fatalf("first hit: ts=%v delta=%+v", ts, d)
	}
	// Still pending: no delta written again.
	_, d = tr.apply(at(10), hits("a"))
	if !d.empty() {
		t.Fatalf("steady pending produced delta: %+v", d)
	}
	// Blip clears pending.
	_, d = tr.apply(at(12), nil)
	if len(d.PendingCleared) != 1 || d.PendingCleared[0] != "a" {
		t.Fatalf("blip should clear pending: %+v", d)
	}

	// Seed pending across restart: fires at remaining FOR, keeping original since.
	tr = NewTracker(r, nil)
	tr.SeedPending(map[string]time.Time{"a": at(0)})
	if ts, d = tr.apply(at(20), hits("a")); len(ts) != 0 || !d.empty() {
		t.Fatalf("before seeded FOR elapsed: ts=%v delta=%+v", ts, d)
	}
	ts, d = tr.apply(at(31), hits("a"))
	if got := states(ts); got != "firing:a" || !ts[0].Since.Equal(at(0)) {
		t.Fatalf("seeded FOR fire: %q since=%v", got, ts)
	}
	if len(d.PendingCleared) != 1 || d.PendingCleared[0] != "a" {
		t.Fatalf("firing should clear pending: %+v", d)
	}

	// Clearing delta on absence and recovery.
	ts, d = tr.apply(at(40), nil)
	if len(ts) != 0 || !d.ClearingSet["a"].Equal(at(40)) {
		t.Fatalf("first absence: ts=%v delta=%+v", ts, d)
	}
	if _, d = tr.apply(at(45), nil); !d.empty() {
		t.Fatalf("steady clearing produced delta: %+v", d)
	}
	if _, d = tr.apply(at(48), hits("a")); len(d.ClearingCleared) != 1 || d.ClearingCleared[0] != "a" {
		t.Fatalf("recovery should clear clearing clock: %+v", d)
	}

	// Seed clearing across restart: resolves after remaining RESOLVE_FOR.
	tr = NewTracker(r, []Firing{{Key: "a", Since: at(0), ClearingSince: at(40)}})
	if ts, d = tr.apply(at(55), nil); len(ts) != 0 || !d.empty() {
		t.Fatalf("before seeded RESOLVE_FOR elapsed: ts=%v delta=%+v", ts, d)
	}
	if ts, _ = tr.apply(at(61), nil); states(ts) != "resolved:a" {
		t.Fatalf("seeded RESOLVE_FOR resolve: %q", states(ts))
	}

	// FOR=0 fires immediately without emitting pending deltas.
	r0, _ := ParseRule("r0", "SELECT 1 AS key")
	tr0 := NewTracker(r0, nil)
	ts, d = tr0.apply(at(0), hits("a"))
	if states(ts) != "firing:a" || !d.empty() {
		t.Fatalf("FOR=0 immediate fire: ts=%q delta=%+v", states(ts), d)
	}

	// Adopting a firing alert while pending clears pending on next eval.
	tr = NewTracker(r, nil)
	tr.SeedPending(map[string]time.Time{"a": at(0)})
	tr.Adopt(Firing{Key: "a", Since: at(0)})
	if _, d = tr.apply(at(5), hits("a")); len(d.PendingCleared) != 1 || d.PendingCleared[0] != "a" {
		t.Fatalf("adopted alert should clear stale pending: %+v", d)
	}
}

func TestSilenceMatchesAlert(t *testing.T) {
	labels := map[string]string{"sensor_id": "s1", "zone": "north", "empty": ""}
	cases := []struct {
		name string
		sil  Silence
		rule string
		key  string
		sev  string
		want bool
	}{
		{"rule only match", Silence{Rule: "hot"}, "hot", "s1", "critical", true},
		{"rule only miss", Silence{Rule: "hot"}, "cold", "s1", "critical", false},
		{"rule and key match", Silence{Rule: "hot", Key: "s1"}, "hot", "s1", "critical", true},
		{"rule and key miss", Silence{Rule: "hot", Key: "s2"}, "hot", "s1", "critical", false},
		{"severity wildcard rule match", Silence{Severity: "CRITICAL"}, "hot", "s1", "critical", true},
		{"severity miss", Silence{Severity: "warning"}, "hot", "s1", "critical", false},
		{"labels match", Silence{Labels: map[string]string{"sensor_id": "s1", "zone": "north"}}, "hot", "s1", "critical", true},
		{"labels empty value match", Silence{Labels: map[string]string{"empty": ""}}, "hot", "s1", "critical", true},
		{"labels missing key miss", Silence{Labels: map[string]string{"missing": ""}}, "hot", "s1", "critical", false},
		{"labels value miss", Silence{Labels: map[string]string{"zone": "south"}}, "hot", "s1", "critical", false},
		{"combined match", Silence{Rule: "hot", Severity: "critical", Labels: map[string]string{"zone": "north"}}, "hot", "s1", "critical", true},
		{"combined miss on label", Silence{Rule: "hot", Severity: "critical", Labels: map[string]string{"zone": "south"}}, "hot", "s1", "critical", false},
	}
	for _, tc := range cases {
		if got := tc.sil.MatchesAlert(tc.rule, tc.key, tc.sev, labels); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
	// Matches (without severity/labels) must not match scoped silences.
	if (Silence{Rule: "hot", Severity: "critical"}).Matches("hot", "s1") {
		t.Error("Matches returned true for severity-scoped silence")
	}
	if (Silence{Rule: "hot", Labels: map[string]string{"zone": "north"}}).Matches("hot", "s1") {
		t.Error("Matches returned true for label-scoped silence")
	}
	if !(Silence{Rule: "hot"}).Matches("hot", "s1") {
		t.Error("Matches returned false for rule-only silence")
	}
}
