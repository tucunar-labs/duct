package web

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

// nbFixture is an app with a controllable clock and a logged-in session.
type nbFixture struct {
	a    *app
	sess session
	now  time.Time
}

func newNBFixture(t *testing.T) *nbFixture {
	t.Helper()
	f := &nbFixture{now: time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)}
	f.a = newApp(nil, nil, appConfig{sessionTTL: 12 * time.Hour, idleTimeout: time.Hour, nbPort: "8485", rowLimit: 10})
	f.a.store.now = func() time.Time { return f.now }
	f.sess, _ = f.a.store.create(contract.Identity{User: "ana", Role: "analistas"})
	return f
}

func (f *nbFixture) consoleReq() *http.Request {
	r := httptest.NewRequest("GET", "http://127.0.0.1:8484/notebooks/x", http.NoBody)
	return r
}

// ticket mints a ticket the way the console page does and returns its path+query on the notebook origin.
func (f *nbFixture) ticket(t *testing.T, mode, name string) string {
	t.Helper()
	src, origin := f.a.ticketURL(f.consoleReq(), f.sess, mode, name)
	u, err := url.Parse(src)
	if err != nil || origin != "http://127.0.0.1:8485" || u.Host != "127.0.0.1:8485" || u.Path != "/nb-auth" {
		t.Fatalf("ticket url %q origin %q (%v)", src, origin, err)
	}
	return u.RequestURI()
}

func (f *nbFixture) redeem(path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	f.a.nbRoutes().ServeHTTP(w, httptest.NewRequest("GET", "http://127.0.0.1:8485"+path, http.NoBody))
	return w
}

func (f *nbFixture) proxy(method, path, cookie string, hdr map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://127.0.0.1:8485"+path, http.NoBody)
	if cookie != "" {
		r.Header.Set("Cookie", cookie)
	}
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	f.a.nbRoutes().ServeHTTP(w, r)
	return w
}

func nbCookieOf(t *testing.T, w *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	for _, c := range w.Result().Cookies() {
		if c.Name == nbCookie {
			return c
		}
	}
	t.Fatalf("no %s cookie in %v", nbCookie, w.Result().Header)
	return nil
}

func TestNotebookTicketIsSingleUseAndShortLived(t *testing.T) {
	f := newNBFixture(t)
	p := f.ticket(t, "edit", "hello")
	w := f.redeem(p)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/nb/edit/hello/" {
		t.Fatalf("first redeem: %d %s", w.Code, w.Header().Get("Location"))
	}
	c := nbCookieOf(t, w)
	if !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Path != "/nb/edit/hello/" {
		t.Errorf("cookie attributes: %+v", c)
	}
	if time.Duration(c.MaxAge)*time.Second > 12*time.Hour {
		t.Errorf("cookie outlives the console session: max-age %d", c.MaxAge)
	}
	if w := f.redeem(p); w.Code != http.StatusForbidden || len(w.Result().Cookies()) != 0 {
		t.Errorf("a ticket worked twice: %d", w.Code)
	}
	// 31 s old: expired, even if never used
	p = f.ticket(t, "run", "hello")
	f.now = f.now.Add(ticketTTL + time.Second)
	if w := f.redeem(p); w.Code != http.StatusForbidden || len(w.Result().Cookies()) != 0 {
		t.Errorf("an expired ticket worked: %d", w.Code)
	}
	// a ticket of a session that logged out
	f.now = f.now.Add(time.Minute)
	p = f.ticket(t, "run", "hello")
	f.a.store.revoke(f.sess)
	if w := f.redeem(p); w.Code != http.StatusForbidden {
		t.Errorf("a ticket of a logged-out session worked: %d", w.Code)
	}
	// garbage, empty, and a console session cookie used as ticket
	_, val := f.a.store.create(contract.Identity{User: "x", Role: "y"})
	for _, tk := range []string{"", "garbage", val} {
		if w := f.redeem("/nb-auth?t=" + url.QueryEscape(tk)); w.Code != http.StatusForbidden {
			t.Errorf("ticket %.10q: %d", tk, w.Code)
		}
	}
}

func TestNotebookCookieBindingAndLifetime(t *testing.T) {
	f := newNBFixture(t)
	w := f.redeem(f.ticket(t, "run", "hello"))
	c := nbCookieOf(t, w)
	ck := c.Name + "=" + c.Value
	// Valid: it passes the authentication and reaches the (absent) notebook service.
	if w := f.proxy("GET", "/nb/run/hello/x", ck, nil); w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "notebooks not available") {
		t.Errorf("valid cookie: %d %s", w.Code, w.Body.String())
	}
	// Bound to its notebook and mode.
	for _, p := range []string{"/nb/run/other/x", "/nb/edit/hello/x"} {
		if w := f.proxy("GET", p, ck, nil); w.Code != http.StatusUnauthorized {
			t.Errorf("cookie reused on %s: %d", p, w.Code)
		}
	}
	// A websocket upgrade is refused before it happens.
	if w := f.proxy("GET", "/nb/run/other/ws", ck, map[string]string{"Upgrade": "websocket"}); w.Code != http.StatusForbidden {
		t.Errorf("ws with a foreign cookie: %d", w.Code)
	}
	// The console's own cookie is nothing here, nor are cookies of other purposes.
	_, sessVal := f.a.store.create(contract.Identity{User: "ana", Role: "duct_admin"})
	if w := f.proxy("GET", "/nb/run/hello/x", sessionCookie+"="+sessVal, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("the console cookie was accepted on the notebook origin: %d", w.Code)
	}
	if w := f.proxy("GET", "/nb/run/hello/x", nbCookie+"="+sessVal, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("a session cookie value was accepted as a notebook cookie: %d", w.Code)
	}
	tk := strings.TrimPrefix(f.ticket(t, "run", "hello"), "/nb-auth?t=")
	tk, _ = url.QueryUnescape(tk)
	if w := f.proxy("GET", "/nb/run/hello/x", nbCookie+"="+tk, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("a ticket was accepted as a notebook cookie: %d", w.Code)
	}
	// Cross-site requests are stopped even with the cookie.
	for _, h := range []map[string]string{
		{"Sec-Fetch-Site": "cross-site"},
		{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "cors"},
		{"Origin": "http://evil.example"},
	} {
		if w := f.proxy("GET", "/nb/run/hello/x", ck, h); w.Code != http.StatusForbidden {
			t.Errorf("headers %v: %d, want 403", h, w.Code)
		}
	}
	// The console's iframe navigation (same-site, not same-origin) is the one cross-origin request that passes.
	if w := f.proxy("GET", "/nb/run/hello/", ck, map[string]string{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Dest": "iframe"}); w.Code == http.StatusForbidden {
		t.Errorf("the iframe navigation was refused: %d", w.Code)
	}
	// There are no console endpoints on this origin.
	for _, p := range []string{"/catalog", "/sql/run", "/logout", "/login", "/notebooks", "/static/app.css"} {
		if w := f.proxy("GET", p, sessionCookie+"="+sessVal, nil); w.Code != http.StatusNotFound {
			t.Errorf("%s on the notebook origin: %d, want 404", p, w.Code)
		}
	}
	// Idle: it dies after idle_timeout (1 h here) without use.
	f.now = f.now.Add(61 * time.Minute)
	if w := f.proxy("GET", "/nb/run/hello/x", ck, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("idle cookie: %d", w.Code)
	}
	// Logout kills it at once.
	f3 := newNBFixture(t)
	ck3 := nbCookieOf(t, f3.redeem(f3.ticket(t, "run", "hello")))
	if w := f3.proxy("GET", "/nb/run/hello/x", ck3.Name+"="+ck3.Value, nil); w.Code != http.StatusNotFound {
		t.Fatalf("fresh cookie: %d", w.Code)
	}
	f3.a.store.revoke(f3.sess)
	if w := f3.proxy("GET", "/nb/run/hello/x", ck3.Name+"="+ck3.Value, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("the notebook cookie survived the console logout: %d", w.Code)
	}
}

func TestNotebookCookieEndsWithTheSession(t *testing.T) {
	f := newNBFixture(t)
	ck := nbCookieOf(t, f.redeem(f.ticket(t, "run", "hello")))
	val := ck.Name + "=" + ck.Value
	// the idle timeout slides with use (the browser stores the renewed cookie)...
	for range 20 {
		f.now = f.now.Add(30 * time.Minute)
		if f.now.After(f.sess.expires) {
			break
		}
		w := f.proxy("GET", "/nb/run/hello/x", val, nil)
		if w.Code != http.StatusNotFound {
			t.Fatalf("active cookie at %s: %d", f.now.Sub(f.sess.issued), w.Code)
		}
		for _, c := range w.Result().Cookies() {
			if c.Name == nbCookie {
				val = c.Name + "=" + c.Value
			}
		}
	}
	// ...but not past the console session's absolute timeout (12 h).
	f.now = f.sess.expires.Add(time.Second)
	if w := f.proxy("GET", "/nb/run/hello/x", val, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("the notebook cookie outlived the console session: %d", w.Code)
	}
}

func TestConsoleRefusesCrossOriginReads(t *testing.T) {
	f := newNBFixture(t)
	_, val := f.a.store.create(contract.Identity{User: "ana", Role: "analistas"})
	do := func(method string, hdr map[string]string) int {
		r := httptest.NewRequest(method, "http://127.0.0.1:8484/static/app.css", http.NoBody)
		r.Header.Set("Cookie", sessionCookie+"="+val)
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		f.a.routes().ServeHTTP(w, r)
		return w.Code
	}
	// the notebook origin is same-site: the cookie travels, but its scripts get nothing
	for _, h := range []map[string]string{
		{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "cors"},
		{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "no-cors"},
		{"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Mode": "cors"},
	} {
		if code := do("GET", h); code != http.StatusForbidden {
			t.Errorf("GET %v: %d, want 403", h, code)
		}
	}
	if code := do("POST", map[string]string{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "cors"}); code != http.StatusForbidden {
		t.Errorf("cross-origin POST: %d", code)
	}
	if code := do("GET", map[string]string{"Sec-Fetch-Site": "same-origin", "Sec-Fetch-Mode": "cors"}); code != http.StatusOK {
		t.Errorf("same-origin GET: %d", code)
	}
	if code := do("GET", map[string]string{"Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "navigate"}); code != http.StatusOK {
		t.Errorf("same-site navigation: %d", code)
	}
}

func TestNBHostLabelAndParseNBURL(t *testing.T) {
	// Distinct notebook names must never collide even when they differ only by case or _ vs -.
	seen := map[string]string{}
	names := []string{"hello", "Hello", "a_b", "a-b", "A_B", "nb", "_", strings.Repeat("a", 64), strings.Repeat("a", 63) + "b"}
	for _, n := range names {
		lbl := nbHostLabel(n)
		if len(lbl) == 0 || len(lbl) > 63 || strings.HasPrefix(lbl, "-") || strings.HasSuffix(lbl, "-") || strings.ContainsAny(lbl, "_ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
			t.Errorf("invalid DNS label for %q: %q (len=%d)", n, lbl, len(lbl))
		}
		if prev, dup := seen[lbl]; dup {
			t.Errorf("DNS label collision: %q and %q both mapped to %q", prev, n, lbl)
		}
		seen[lbl] = n
	}
	first := nbHostLabel("hello")
	second := nbHostLabel("hello")
	if first != second {
		t.Error("nbHostLabel is not deterministic")
	}

	// Valid plain and template URLs.
	for _, tc := range []struct {
		in      string
		want    string
		perName bool
	}{
		{"https://nb.example.com", "https://nb.example.com", false},
		{"https://nb.example.com/", "https://nb.example.com", false},
		{"https://{name}.nb.example.com", "https://{name}.nb.example.com", true},
		{"https://nb-{name}.example.com:8443/", "https://nb-{name}.example.com:8443", true},
		{"http://{name}.localhost:8485", "http://{name}.localhost:8485", true},
	} {
		got, per, err := parseNBURL(tc.in)
		if err != nil || got != tc.want || per != tc.perName {
			t.Errorf("parseNBURL(%q) = (%q, %v, %v), want (%q, %v, nil)", tc.in, got, per, err, tc.want, tc.perName)
		}
	}
	// Invalid URLs.
	for _, bad := range []string{
		"ftp://nb.example.com",
		"https://{name}.{name}.example.com",
		"https://nb.example.com/{name}",
		"https://nb.example.com:{name}",
		"https://user:{name}@nb.example.com",
		"https://{name}.nb.example.com/path",
		"https://{name}.nb.example.com?q=1",
		"https://{name}.nb.example.com#frag",
		"https://very-long-prefix-{name}.nb.example.com", // 17 + 49 = 66 > 63
	} {
		if got, per, err := parseNBURL(bad); err == nil {
			t.Errorf("parseNBURL(%q) unexpectedly succeeded: (%q, %v)", bad, got, per)
		}
	}
}

func TestNotebookPerOriginLoopback(t *testing.T) {
	var wmod Web
	if err := wmod.Init(t.Context(), contract.Config{"listen": "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wmod.Close() }()
	if !wmod.nbPerOrigin || wmod.nbPool == nil {
		t.Fatal("default loopback config must enable per-notebook origins")
	}
	if wmod.NotebooksAddr() == "" {
		t.Fatal("NotebooksAddr should remain non-empty")
	}
	a := newApp(nil, nil, appConfig{
		sessionTTL: 12 * time.Hour, idleTimeout: time.Hour,
		nbPort: "8485", nbPool: wmod.nbPool, rowLimit: 10,
	})
	sess, _ := a.store.create(contract.Identity{User: "ana", Role: "analistas"})
	consoleReq := httptest.NewRequest("GET", "http://"+wmod.Addr()+"/notebooks/alpha", http.NoBody)

	srcA, originA := a.ticketURL(consoleReq, sess, "run", "alpha")
	srcB, originB := a.ticketURL(consoleReq, sess, "run", "beta")
	if originA == "" || originB == "" || originA == originB {
		t.Fatalf("expected distinct notebook origins, got A=%q B=%q", originA, originB)
	}
	if _, again := a.ticketURL(consoleReq, sess, "run", "alpha"); again != originA {
		t.Errorf("same notebook should reuse its origin: %q vs %q", again, originA)
	}
	uA, _ := url.Parse(srcA)
	uB, _ := url.Parse(srcB)

	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	// Ticket for alpha must NOT redeem on beta's origin (and must NOT be burned).
	resp, err := client.Get(originB + uA.RequestURI())
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("alpha ticket on beta origin: %d, want 403", resp.StatusCode)
	}
	// Ticket for alpha STILL redeems on alpha's own origin.
	resp, err = client.Get(srcA)
	if err != nil {
		t.Fatal(err)
	}
	ckA := ""
	for _, c := range resp.Cookies() {
		if c.Name == nbCookie {
			ckA = c.Name + "=" + c.Value
		}
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || ckA == "" {
		t.Fatalf("alpha ticket on alpha origin: %d cookie=%q", resp.StatusCode, ckA)
	}

	// Base listener serves 404 when per-origin mode is active.
	_, baseNB := wmod.Handlers(nil, nil)
	rw := httptest.NewRecorder()
	baseNB.ServeHTTP(rw, httptest.NewRequest("GET", "http://"+wmod.NotebooksAddr()+"/nb/run/alpha/", http.NoBody))
	if rw.Code != http.StatusNotFound {
		t.Errorf("base listener in per-origin mode: %d, want 404", rw.Code)
	}

	// Origin A refuses paths for notebook B (404 with strict CSP).
	req, _ := http.NewRequest("GET", originA+"/nb/run/beta/x", http.NoBody)
	req.Header.Set("Cookie", ckA)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(resp.Header.Get("Content-Security-Policy"), "default-src 'none'") {
		t.Errorf("alpha origin serving beta path: %d csp=%q", resp.StatusCode, resp.Header.Get("Content-Security-Policy"))
	}

	// Alpha's cookie replayed on origin B for /nb/run/alpha/ is rejected (404).
	req, _ = http.NewRequest("GET", originB+"/nb/run/alpha/x", http.NoBody)
	req.Header.Set("Cookie", ckA)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("beta origin serving alpha path: %d, want 404", resp.StatusCode)
	}

	// Alpha's cookie replayed on origin B for /nb/run/beta/ is rejected (401 HTTP, 403 WS).
	req, _ = http.NewRequest("GET", originB+"/nb/run/beta/x", http.NoBody)
	req.Header.Set("Cookie", ckA)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("alpha cookie on beta: %d, want 401", resp.StatusCode)
	}
	req, _ = http.NewRequest("GET", originB+"/nb/run/beta/ws", http.NoBody)
	req.Header.Set("Cookie", ckA)
	req.Header.Set("Upgrade", "websocket")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("alpha cookie WS on beta: %d, want 403", resp.StatusCode)
	}

	// Redeem beta's ticket on beta's origin, verify cross-origin call from origin A is rejected (403).
	resp, err = client.Get(srcB)
	if err != nil {
		t.Fatal(err)
	}
	ckB := ""
	for _, c := range resp.Cookies() {
		if c.Name == nbCookie {
			ckB = c.Name + "=" + c.Value
		}
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || ckB == "" {
		t.Fatalf("beta ticket on beta origin: %d cookie=%q", resp.StatusCode, ckB)
	}
	_ = uB
	req, _ = http.NewRequest("GET", originB+"/nb/run/beta/x", http.NoBody)
	req.Header.Set("Cookie", ckB)
	req.Header.Set("Origin", originA)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-origin request from alpha to beta: %d, want 403", resp.StatusCode)
	}

	// Removing alpha closes its listener cleanly.
	a.nbPool.remove("alpha")
	if _, err := client.Get(originA + "/nb/run/alpha/"); err == nil {
		t.Error("expected alpha listener to be closed after remove")
	}
}

func TestNotebookPerOriginTemplate(t *testing.T) {
	tmpl, perName, err := parseNBURL("https://{name}.nb.example.com")
	if err != nil || !perName {
		t.Fatalf("parseNBURL failed: %v (perName=%v)", err, perName)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	a := newApp(nil, nil, appConfig{
		sessionTTL: 12 * time.Hour, idleTimeout: time.Hour,
		nbURL: tmpl, nbURLPerName: true, rowLimit: 10,
	})
	a.store.now = func() time.Time { return now }
	sess, _ := a.store.create(contract.Identity{User: "ana", Role: "analistas"})
	consoleReq := httptest.NewRequest("GET", "https://duct.example.com/notebooks/alpha", http.NoBody)

	srcA, originA := a.ticketURL(consoleReq, sess, "edit", "alpha")
	_, originB := a.ticketURL(consoleReq, sess, "edit", "beta")
	if originA == originB {
		t.Fatalf("expected distinct template origins, both %q", originA)
	}
	uA, err := url.Parse(srcA)
	if err != nil || uA.Scheme != "https" || uA.Host != originHost(originA) {
		t.Fatalf("unexpected ticket URL %q", srcA)
	}
	hostA, hostB := originHost(originA), originHost(originB)
	h := a.nbRoutes()

	// Wrong host cannot redeem alpha's ticket (403, ticket not consumed).
	rw := httptest.NewRecorder()
	h.ServeHTTP(rw, httptest.NewRequest("GET", "https://"+hostB+uA.RequestURI(), http.NoBody))
	if rw.Code != http.StatusForbidden {
		t.Errorf("wrong host ticket redeem: %d, want 403", rw.Code)
	}
	// Right host (case-insensitive) redeems it.
	rw = httptest.NewRecorder()
	h.ServeHTTP(rw, httptest.NewRequest("GET", "https://"+strings.ToUpper(hostA)+uA.RequestURI(), http.NoBody))
	if rw.Code != http.StatusSeeOther {
		t.Fatalf("right host ticket redeem: %d", rw.Code)
	}
	ckA := nbCookieOf(t, rw)
	ck := ckA.Name + "=" + ckA.Value

	// Right host reaches handler (404 "notebooks not available" because q == nil).
	r := httptest.NewRequest("GET", "https://"+hostA+"/nb/edit/alpha/x", http.NoBody)
	r.Header.Set("Cookie", ck)
	rw = httptest.NewRecorder()
	h.ServeHTTP(rw, r)
	if rw.Code != http.StatusNotFound || !strings.Contains(rw.Body.String(), "notebooks not available") {
		t.Errorf("right host proxy: %d %q", rw.Code, rw.Body.String())
	}
	// Alpha path on beta host returns 404 (not served there at all).
	r = httptest.NewRequest("GET", "https://"+hostB+"/nb/edit/alpha/x", http.NoBody)
	r.Header.Set("Cookie", ck)
	rw = httptest.NewRecorder()
	h.ServeHTTP(rw, r)
	if rw.Code != http.StatusNotFound || strings.Contains(rw.Body.String(), "notebooks not available") {
		t.Errorf("alpha path on beta host: %d %q", rw.Code, rw.Body.String())
	}
	// Explicit single notebooks_listen with a plain notebooks_url keeps shared origin behavior.
	var wmod Web
	if err := wmod.Init(t.Context(), contract.Config{"listen": "127.0.0.1:0", "notebooks_url": "https://{name}.nb.example.com"}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wmod.Close() }()
	if !wmod.nbURLPerName || wmod.nbPerOrigin {
		t.Errorf("template mode flags: nbURLPerName=%v nbPerOrigin=%v", wmod.nbURLPerName, wmod.nbPerOrigin)
	}
}
