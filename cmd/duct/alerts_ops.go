package main

import (
	"context"
	"fmt"
	"io"
	"os/user"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/alonsoburon/duct/core/alerts"
	contract "github.com/alonsoburon/duct/core/contract/v1"
	"github.com/alonsoburon/duct/core/project"
)

type labelFlags map[string]string

func (l labelFlags) String() string {
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + l[k]
	}
	return strings.Join(parts, ",")
}

func (l labelFlags) Set(raw string) error {
	k, v, ok := strings.Cut(raw, "=")
	if !ok || k == "" {
		return fmt.Errorf("label %q must be key=value", raw)
	}
	l[k] = v
	return nil
}

// alertsOps are the subcommands that only touch the Duct state (no Kafka):
//
//	duct alerts status
//	duct alerts silences
//	duct alerts silence [<rule>] [--key K] [--severity S] [--label k=v ...] --for 2h --reason "..."
//	duct alerts unsilence <id>
//
// `rest` are the arguments left after the subcommand word (flags may come
// before or after the positional ones).
func alertsOps(ctx context.Context, sub, dir string, rest []string, stdout, stderr io.Writer) error {
	fs, pdir := newFlags("alerts "+sub, stderr)
	key := fs.String("key", "", "silence: only this alert key (default: every key)")
	severity := fs.String("severity", "", "silence: only this severity (info, warning, error, critical)")
	labels := labelFlags{}
	fs.Var(labels, "label", "silence: only alerts matching key=value (repeatable)")
	forD := fs.String("for", "", "silence: how long, e.g. 30m, 2h, 1d (required)")
	reason := fs.String("reason", "", "silence: why (required)")
	pos, err := parseInterleaved(fs, rest)
	if err != nil {
		return err
	}
	if *pdir != "" {
		dir = *pdir
	}
	p, err := findProject(dir)
	if err != nil {
		return err
	}
	eng, err := openEngine(ctx, p, false)
	if err != nil {
		return err
	}
	defer func() { _ = eng.Close() }()
	if _, err := project.Migrate(ctx, eng); err != nil {
		return err
	}
	now := time.Now().UTC()
	switch sub {
	case "status":
		return alertsStatus(ctx, p, eng, now, stdout)
	case "silences":
		return printSilences(ctx, eng, now, stdout)
	case "silence":
		if len(pos) > 1 {
			return usageErr("alerts silence takes at most one rule name: duct alerts silence [<rule>] [--key K] [--severity S] [--label k=v] --for 2h --reason ...")
		}
		var ruleName string
		if len(pos) == 1 {
			ruleName = pos[0]
		}
		sev := strings.ToLower(strings.TrimSpace(*severity))
		if sev != "" && !alerts.ValidSeverity(sev) {
			return usageErr("--severity %q must be info, warning, error or critical", *severity)
		}
		if ruleName == "" && *key == "" && sev == "" && len(labels) == 0 {
			return usageErr("alerts silence needs a rule name, --key, --severity or --label")
		}
		if *forD == "" || *reason == "" {
			return usageErr("alerts silence needs --for and --reason")
		}
		d, err := project.ParseAuditDuration(*forD)
		if err != nil || d <= 0 {
			return usageErr("--for %q: use a duration like 30m, 2h or 1d", *forD)
		}
		if ruleName != "" {
			rules, err := alerts.LoadRules(p.Root)
			if err != nil {
				return err
			}
			known := false
			for _, r := range rules {
				known = known || r.Name == ruleName
			}
			if !known {
				return fmt.Errorf("no rule %q in %s/", ruleName, alerts.Dir)
			}
		}
		by := "cli"
		if u, err := user.Current(); err == nil {
			by = u.Username
		}
		var labelMap map[string]string
		if len(labels) > 0 {
			labelMap = map[string]string(labels)
		}
		s, err := alerts.AddSilenceMatch(ctx, eng, alerts.Silence{
			Rule:     ruleName,
			Key:      *key,
			Severity: sev,
			Labels:   labelMap,
			Reason:   *reason,
			By:       by,
		}, d, now)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(stdout, "silenced %s until %s (id %d)\n", formatSilenceTarget(s), s.Expires.Format(time.RFC3339), s.ID)
		return nil
	default: // unsilence
		if len(pos) != 1 {
			return usageErr("alerts unsilence needs the id shown by `duct alerts silences`")
		}
		id, err := strconv.ParseInt(pos[0], 10, 64)
		if err != nil {
			return usageErr("silence id %q is not a number", pos[0])
		}
		ok, err := alerts.RemoveSilence(ctx, eng, id)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no silence with id %d", id)
		}
		_, _ = fmt.Fprintf(stdout, "silence %d removed\n", id)
		return nil
	}
}

func formatSilenceTarget(s alerts.Silence) string {
	rule := s.Rule
	if rule == "" {
		rule = "*"
	}
	var parts []string
	parts = append(parts, rule)
	if s.Key != "" {
		parts = append(parts, "["+s.Key+"]")
	}
	if s.Severity != "" {
		parts = append(parts, "severity="+s.Severity)
	}
	if len(s.Labels) > 0 {
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, k+"="+s.Labels[k])
		}
	}
	return strings.Join(parts, " ")
}

func formatSilenceMatchers(s alerts.Silence) string {
	var parts []string
	if s.Severity != "" {
		parts = append(parts, "severity="+s.Severity)
	}
	if len(s.Labels) > 0 {
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, k+"="+s.Labels[k])
		}
	}
	return strings.Join(parts, " ")
}

func printSilences(ctx context.Context, eng contract.Engine, now time.Time, stdout io.Writer) error {
	ss, err := alerts.ActiveSilences(ctx, eng, now)
	if err != nil {
		return err
	}
	if len(ss) == 0 {
		_, _ = fmt.Fprintln(stdout, "no active silences")
		return nil
	}
	for _, s := range ss {
		rule := s.Rule
		if rule == "" {
			rule = "*"
		}
		key := s.Key
		if key == "" {
			key = "*"
		}
		match := formatSilenceMatchers(s)
		if match != "" {
			match = "\t" + match
		}
		_, _ = fmt.Fprintf(stdout, "%d\t%s\t%s%s\tuntil %s (in %s)\tby %s\t%s\n", s.ID, rule, key, match,
			s.Expires.Format(time.RFC3339), s.Expires.Sub(now).Round(time.Second), s.By, s.Reason)
	}
	return nil
}

// alertsStatus: the rules, the alerts in the shared state and the silences.
func alertsStatus(ctx context.Context, p *project.Project, eng contract.Engine, now time.Time, stdout io.Writer) error {
	rules, err := alerts.LoadRules(p.Root)
	if err != nil {
		return err
	}
	rows, err := alerts.ListState(ctx, eng)
	if err != nil {
		return err
	}
	ss, err := alerts.ActiveSilences(ctx, eng, now)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "%d rules, %d alerts in the state, %d active silences\n", len(rules), len(rows), len(ss))
	for _, r := range rules {
		var extra []string
		if r.For > 0 {
			extra = append(extra, "for "+r.For.String())
		}
		if r.ResolveFor > 0 {
			extra = append(extra, "resolve_for "+r.ResolveFor.String())
		}
		if r.Repeat > 0 {
			extra = append(extra, "repeat "+r.Repeat.String())
		}
		_, _ = fmt.Fprintf(stdout, "rule %-20s every %-6s severity %-8s %s\n", r.Name, r.Every, r.Severity, strings.Join(extra, " "))
	}
	for _, a := range rows {
		labels := make(map[string]string, len(a.Labels)+1)
		for k, v := range a.Labels {
			labels[k] = v
		}
		if a.Severity != "" {
			labels["severity"] = a.Severity
		}
		silenced := ""
		for _, s := range ss {
			if s.MatchesAlert(a.Rule, a.Key, a.Severity, labels) {
				silenced = fmt.Sprintf("  SILENCED #%d until %s: %s", s.ID, s.Expires.Format(time.RFC3339), s.Reason)
				break
			}
		}
		clearing := ""
		if !a.ClearingSince.IsZero() {
			clearing = fmt.Sprintf(" (clearing since %s)", a.ClearingSince.Format(time.RFC3339))
		}
		notified := "never"
		if !a.NotifiedAt.IsZero() {
			notified = a.NotifiedAt.Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(stdout, "%-8s %s [%s] %s since %s, notified %s, holder %s%s%s\n", a.Status, a.Rule, orDash(a.Key), a.Severity,
			a.Since.Format(time.RFC3339), notified, orDash(a.Holder), clearing, silenced)
	}
	if len(ss) > 0 {
		_, _ = fmt.Fprintln(stdout, "silences:")
		return printSilences(ctx, eng, now, stdout)
	}
	return nil
}
