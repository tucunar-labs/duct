package notebooks

import (
	"testing"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

func makePerms(grants []grantKey, filters map[string]string, masks map[string]map[string]string) *rolePerms {
	p := &rolePerms{
		grants:  map[grantKey]bool{},
		filters: map[string]string{},
		masks:   map[string]map[string]string{},
	}
	for _, g := range grants {
		p.grants[grantKey{relation: normIdent(g.relation), privilege: normIdent(g.privilege)}] = true
	}
	for rel, pred := range filters {
		p.filters[normIdent(rel)] = normExpr(pred)
	}
	for rel, cols := range masks {
		nr := normIdent(rel)
		p.masks[nr] = map[string]string{}
		for col, expr := range cols {
			p.masks[nr][normIdent(col)] = normExpr(expr)
		}
	}
	return p
}

func TestRolePermsContains(t *testing.T) {
	selCust := grantKey{relation: "gold.customers", privilege: "select"}
	selSales := grantKey{relation: "gold.sales", privilege: "select"}

	admin := &rolePerms{admin: true}
	empty := makePerms(nil, nil, nil)
	senior := makePerms([]grantKey{selCust, selSales}, nil, nil)
	custAll := makePerms([]grantKey{selCust}, nil, nil)
	custCL := makePerms([]grantKey{selCust}, map[string]string{"gold.customers": "region = 'CL'"}, nil)
	custCLSpaces := makePerms([]grantKey{selCust}, map[string]string{"GOLD.CUSTOMERS": "region  =  'CL'"}, nil)
	custAR := makePerms([]grantKey{selCust}, map[string]string{"gold.customers": "region = 'AR'"}, nil)
	custCLMasked := makePerms(
		[]grantKey{selCust},
		map[string]string{"gold.customers": "region = 'CL'"},
		map[string]map[string]string{"gold.customers": {"rut": "'***'"}},
	)
	custCLMaskedNull := makePerms(
		[]grantKey{selCust},
		map[string]string{"gold.customers": "region = 'CL'"},
		map[string]map[string]string{"gold.customers": {"rut": "NULL"}},
	)
	sales := makePerms([]grantKey{selSales}, nil, nil)

	tests := []struct {
		name string
		sup  *rolePerms
		sub  *rolePerms
		want bool
	}{
		{"admin contains all", admin, senior, true},
		{"admin contains empty", admin, empty, true},
		{"non-admin never contains admin", senior, admin, false},
		{"same grants with extra table", senior, custAll, true},
		{"missing table", custAll, senior, false},
		{"unfiltered contains filtered", custAll, custCL, true},
		{"filtered does not contain unfiltered", custCL, custAll, false},
		{"equal normalized filter", custCL, custCLSpaces, true},
		{"different filters incomparable", custCL, custAR, false},
		{"unmasked contains masked", custCL, custCLMasked, true},
		{"masked does not contain unmasked", custCLMasked, custCL, false},
		{"different masks incomparable", custCLMasked, custCLMaskedNull, false},
		{"same filter and mask", custCLMasked, custCLMasked, true},
		{"disjoint tables", custAll, sales, false},
		{"any role contains empty", custCLMasked, empty, true},
		{"empty does not contain grant", empty, custCLMasked, false},
		{"stale filter on ungranted table ignored", empty, makePerms(nil, map[string]string{"gold.customers": "1=1"}, nil), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.sup.contains(tc.sub); got != tc.want {
				t.Errorf("contains() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestEvaluateAuthorsPermissionLattice(t *testing.T) {
	selCust := grantKey{relation: "gold.customers", privilege: "select"}
	selSales := grantKey{relation: "gold.sales", privilege: "select"}

	perms := permTable{
		"senior":   makePerms([]grantKey{selCust, selSales}, nil, nil),
		"analista": makePerms([]grantKey{selCust}, map[string]string{"gold.customers": "region = 'CL'"}, map[string]map[string]string{"gold.customers": {"rut": "'***'"}}),
		"junior":   makePerms([]grantKey{selCust}, map[string]string{"gold.customers": "region = 'CL'"}, map[string]map[string]string{"gold.customers": {"rut": "'***'"}}),
		"ventas":   makePerms([]grantKey{selSales}, nil, nil),
		"ar":       makePerms([]grantKey{selCust}, map[string]string{"gold.customers": "region = 'AR'"}, nil),
	}
	users := map[string]userRow{
		"jefa":   {role: AdminRole},
		"sofia":  {role: "senior"},
		"ana":    {role: "analista"},
		"jorge":  {role: "junior"},
		"victor": {role: "ventas"},
		"ariel":  {role: "ar"},
	}

	eval := func(readerUser string, authors ...string) Verdict {
		r := contract.Identity{User: readerUser, Role: users[readerUser].role}
		return evaluateAuthors(Verdict{RunAs: r.User, RunAsRole: r.Role, Authors: authors}, r, authors, users, perms)
	}

	// Non-admin superset opening subset's notebook runs as subset (no trust prompt).
	if v := eval("sofia", "ana"); !v.Limited || v.NeedTrust || v.RunAs != "ana" || v.RunAsRole != "analista" {
		t.Errorf("senior opening analyst: %+v", v)
	}
	// Subset opening non-admin superset's notebook runs as reader (no escalation, no prompt).
	if v := eval("ana", "sofia"); v.Limited || v.NeedTrust || v.RunAs != "ana" {
		t.Errorf("analyst opening senior: %+v", v)
	}
	// Non-admin roles with equivalent permissions run as reader (no prompt).
	if v := eval("jorge", "ana"); v.Limited || v.NeedTrust || v.RunAs != "jorge" {
		t.Errorf("equivalent perms: %+v", v)
	}
	// Disjoint tables are incomparable and require trust.
	if v := eval("victor", "ana"); !v.NeedTrust {
		t.Errorf("disjoint tables must need trust: %+v", v)
	}
	// Same table with different row filters is incomparable and requires trust.
	if v := eval("ariel", "ana"); !v.NeedTrust {
		t.Errorf("different row filters must need trust: %+v", v)
	}
	// Admin reading nested non-admin roles (junior ⊂ senior) picks the least privileged author.
	if v := eval("jefa", "sofia", "ana"); !v.Limited || v.NeedTrust || v.RunAs != "ana" {
		t.Errorf("admin reading senior+analyst must run as analyst: %+v", v)
	}
	// Admin reading incomparable non-admin roles still requires trust.
	if v := eval("jefa", "victor", "ana"); !v.NeedTrust {
		t.Errorf("admin reading ventas+analyst must need trust: %+v", v)
	}
	// Non-admin reading incomparable + subset still requires trust.
	if v := eval("sofia", "ariel", "ana"); !v.NeedTrust {
		t.Errorf("senior reading ar+analyst must need trust: %+v", v)
	}
	// Non-admin with same explicit grants as admin still cannot contain admin.
	perms["like_admin"] = makePerms([]grantKey{selCust}, nil, nil)
	users["la"] = userRow{role: "like_admin"}
	if v := eval("la", "jefa"); v.Limited || v.NeedTrust || v.RunAs != "la" {
		t.Errorf("non-admin opening admin must run as itself: %+v", v)
	}
	// Non-admin reading admin does not drop to admin even if explicit grants match.
	if v := eval("jefa", "la"); !v.Limited || v.NeedTrust || v.RunAs != "la" {
		t.Errorf("admin opening non-admin with matching grants must run as non-admin: %+v", v)
	}
}
