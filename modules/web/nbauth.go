package web

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	contract "github.com/alonsoburon/duct/core/contract/v1"
)

// The notebook origin (ADR 0006, "Origen aparte"). marimo runs code and renders
// HTML/JS that an editor wrote, so it is never served from the console's origin:
// a second listener (notebooks_listen, ideally a dedicated host name through
// notebooks_url) proxies /nb/{mode}/{name}/... and has no other route.
//
// Access to it is granted by the console, never by the console's cookie:
//
//  1. the page /notebooks/{name} opens the process and mints a TICKET (sealed
//     with the session key, purpose "ticket", valid 30 s, single use) bound to the
//     user, the notebook, the mode, the console session and the console's origin;
//  2. the iframe loads {notebook origin}/nb-auth?t=TICKET; the notebook origin
//     redeems it (once) and sets its own cookie duct_nb: HttpOnly, SameSite=Strict,
//     Path=/nb/{mode}/{name}/, sealed with purpose "cookie", bound to the same
//     user, notebook and mode, idle-limited and ending with the console session
//     (it is rejected as soon as the session is logged out or past its absolute
//     timeout);
//  3. every request and websocket upgrade is authorized by that cookie alone.
//
// The notebook origin never reads duct_session, and has no console endpoint.

const (
	nbCookie  = "duct_nb"
	nbTicket  = "ticket"
	nbGrant   = "cookie"
	ticketTTL = 30 * time.Second
)

// grant is the payload of a ticket and of a notebook cookie.
type grant struct {
	Purpose string `json:"p"`
	ID      string `json:"i"` // ticket id (single use)
	Sid     string `json:"s"` // console session id (revocation)
	User    string `json:"u"`
	Role    string `json:"r"`
	Name    string `json:"n"`
	Mode    string `json:"m"`
	Host    string `json:"h,omitempty"` // expected Host header when per-notebook origin isolation is active
	Anc     string `json:"a"`           // origin of the console, the only one that may frame the notebook
	Exp     int64  `json:"e"`           // ticket: end of its validity
	SessExp int64  `json:"x"`           // absolute timeout of the console session that minted it: the cookie never outlives it
	Seen    int64  `json:"t"`           // cookie: last use (idle timeout)
}

func (g grant) identity() contract.Identity { return contract.Identity{User: g.User, Role: g.Role} }

// seal / open reuse the AEAD of the session keys, with the purpose as additional
// data: a session cookie is never a valid ticket, nor a ticket a valid cookie.
func (s *sessions) sealGrant(g grant) string {
	p, _ := json.Marshal(g)
	k := s.keys[0]
	hdr := append([]byte{cookieVersion, k.id}, g.Purpose...)
	nonce := make([]byte, k.aead.NonceSize())
	mustRand(nonce)
	return base64.RawURLEncoding.EncodeToString(append(append([]byte{cookieVersion, k.id}, nonce...), k.aead.Seal(nil, nonce, p, hdr)...))
}

func (s *sessions) openGrant(purpose, value string) (grant, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(raw) < 2 || raw[0] != cookieVersion {
		return grant{}, false
	}
	hdr := append([]byte{raw[0], raw[1]}, purpose...)
	rest := raw[2:]
	for _, k := range s.keys {
		n := k.aead.NonceSize()
		if k.id != raw[1] || len(rest) < n {
			continue
		}
		pt, err := k.aead.Open(nil, rest[:n], rest[n:], hdr)
		if err != nil {
			continue
		}
		var g grant
		if json.Unmarshal(pt, &g) != nil || g.Purpose != purpose {
			return grant{}, false
		}
		return g, true
	}
	return grant{}, false
}

// revoked tells whether the console session id was logged out.
func (s *sessions) revoked(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.deny[id]
	return ok
}

// usedTickets remembers redeemed ticket ids until they would have expired anyway.
type usedTickets struct {
	mu   sync.Mutex
	used map[string]time.Time
}

// redeem marks id as used; false if it already was.
func (u *usedTickets) redeem(id string, exp, now time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.used == nil {
		u.used = map[string]time.Time{}
	}
	for k, e := range u.used {
		if !now.Before(e) {
			delete(u.used, k)
		}
	}
	if _, dup := u.used[id]; dup {
		return false
	}
	u.used[id] = exp
	return true
}

// nbOriginFor is the origin the browser must use for notebook name, as seen from r.
// "" means there is no notebook listener.
//   - With notebooks_url containing {name} (e.g. https://{name}.nb.example.com),
//     it expands {name} to a deterministic, collision-free DNS label.
//   - With a plain notebooks_url, it returns that shared origin.
//   - In default loopback mode (nbPool != nil), it lazily allocates a dedicated
//     loopback port for that notebook so notebooks do not share an origin.
//   - Otherwise (explicit single notebooks_listen), it uses nbPort.
//
// Note: loopback ports are distinct origins (DOM/fetch/storage isolation) but
// browsers do not isolate cookies by port; in production behind a proxy, use a
// wildcard host template in notebooks_url.
func (a *app) nbOriginFor(r *http.Request, name string) string {
	if a.cfg.nbURL != "" {
		if a.cfg.nbURLPerName {
			return nbURLFromTemplate(a.cfg.nbURL, name)
		}
		return a.cfg.nbURL
	}
	if a.nbPool != nil {
		port := a.nbPool.originPort(name, func() http.Handler { return a.nbRoutesFor(name) })
		if port == "" {
			return ""
		}
		return safeOrigin(a.nbOriginFromHostPort(r, port))
	}
	return safeOrigin(a.nbOriginFromHostPort(r, a.cfg.nbPort))
}

func (a *app) nbPerOriginActive() bool {
	return a.cfg.nbURLPerName || a.nbPool != nil
}

// nbHostLabel turns any valid notebook name into a deterministic, collision-free,
// RFC 1123 DNS label (max 49 bytes: up to 36 slug chars + "-" + 12 hex hash chars).
func nbHostLabel(name string) string {
	sum := sha256.Sum256([]byte(name))
	tag := hex.EncodeToString(sum[:6])
	var b strings.Builder
	prevDash := true
	for _, c := range strings.ToLower(name) {
		switch {
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			b.WriteRune(c)
			prevDash = false
		case !prevDash:
			b.WriteByte('-')
			prevDash = true
		}
		if b.Len() >= 36 {
			break
		}
	}
	slug := strings.TrimRight(b.String(), "-")
	if slug == "" {
		slug = "nb"
	}
	return slug + "-" + tag
}

func nbURLFromTemplate(tmpl, name string) string {
	return safeOrigin(strings.Replace(tmpl, "{name}", nbHostLabel(name), 1))
}

// parseNBURL validates notebooks_url: either a plain origin ("https://nb.example.com")
// or a per-notebook origin template with a single "{name}" placeholder in the host
// ("https://{name}.nb.example.com").
func parseNBURL(s string) (tmpl string, perName bool, err error) {
	if strings.Contains(s, "{name}") {
		if strings.Count(s, "{name}") != 1 {
			return "", false, fmt.Errorf("web: notebooks_url %q may contain {name} only once", s)
		}
		sample := strings.Replace(s, "{name}", nbHostLabel(strings.Repeat("a", 64)), 1)
		u, err := url.Parse(sample)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
			(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
			return "", false, fmt.Errorf("web: notebooks_url %q must look like https://{name}.nb.example.com", s)
		}
		uA, errA := url.Parse(strings.Replace(s, "{name}", "xq7nb9a", 1))
		uB, errB := url.Parse(strings.Replace(s, "{name}", "xq7nb9b", 1))
		if errA != nil || errB != nil || uA.Hostname() == uB.Hostname() {
			return "", false, fmt.Errorf("web: notebooks_url %q must place {name} in the host name", s)
		}
		for _, label := range strings.Split(u.Hostname(), ".") {
			if len(label) == 0 || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
				return "", false, fmt.Errorf("web: notebooks_url %q produces invalid DNS label %q", s, label)
			}
		}
		if safeOrigin(u.Scheme+"://"+u.Host) == "" {
			return "", false, fmt.Errorf("web: notebooks_url %q has characters not allowed in an origin", s)
		}
		return strings.TrimSuffix(s, "/"), true, nil
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", false, fmt.Errorf("web: notebooks_url %q must look like https://nb.example.com", s)
	}
	if safeOrigin(u.Scheme+"://"+u.Host) == "" {
		return "", false, fmt.Errorf("web: notebooks_url %q has characters not allowed in an origin", s)
	}
	return u.Scheme + "://" + u.Host, false, nil
}

func originHost(origin string) string {
	u, err := url.Parse(origin)
	if err != nil {
		return ""
	}
	return u.Host
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

var originRE = regexp.MustCompile(`^https?://[A-Za-z0-9.:\[\]-]+$`)

// safeOrigin returns o if it is a plain scheme://host[:port] (it goes into CSP headers), else "".
func safeOrigin(o string) string {
	if originRE.MatchString(o) {
		return o
	}
	return ""
}

func (a *app) nbOriginFromHostPort(r *http.Request, port string) string {
	if port == "" {
		return ""
	}
	host := r.Host
	if h, _, err := net.SplitHostPort(r.Host); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	scheme := "http"
	if a.isSecure(r) {
		scheme = "https"
	}
	return scheme + "://" + net.JoinHostPort(host, port)
}

// nbPool lazily manages one loopback HTTP listener per notebook name.
type nbPool struct {
	bindHost string
	mu       sync.Mutex
	baseCtx  context.Context
	entries  map[string]*nbEntry
	closed   bool
}

type nbEntry struct {
	ln   net.Listener
	srv  *http.Server
	port string
	done chan struct{}
}

func newNBPool(bindHost string, baseCtx context.Context) *nbPool {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return &nbPool{bindHost: bindHost, baseCtx: baseCtx, entries: map[string]*nbEntry{}}
}

func (p *nbPool) setBaseContext(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	p.baseCtx = ctx
	p.mu.Unlock()
}

func (p *nbPool) originPort(name string, makeHandler func() http.Handler) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ""
	}
	if e, ok := p.entries[name]; ok {
		return e.port
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(p.bindHost, "0"))
	if err != nil {
		slog.Warn("web: failed to bind per-notebook origin listener", "notebook", name, "host", p.bindHost, "err", err)
		return ""
	}
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		slog.Warn("web: failed to read per-notebook origin port", "notebook", name, "err", err)
		return ""
	}
	baseCtx := p.baseCtx
	srv := &http.Server{
		Handler:           makeHandler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	e := &nbEntry{ln: ln, srv: srv, port: port, done: make(chan struct{})}
	p.entries[name] = e
	go func() {
		defer close(e.done)
		_ = srv.Serve(ln)
	}()
	return port
}

func (p *nbPool) remove(name string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	e, ok := p.entries[name]
	if ok {
		delete(p.entries, name)
	}
	p.mu.Unlock()
	if ok {
		shutdownNBEntry(context.Background(), e)
	}
}

func (p *nbPool) close(ctx context.Context) {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed && len(p.entries) == 0 {
		p.mu.Unlock()
		return
	}
	p.closed = true
	entries := make([]*nbEntry, 0, len(p.entries))
	for name, e := range p.entries {
		entries = append(entries, e)
		delete(p.entries, name)
	}
	p.mu.Unlock()
	var wg sync.WaitGroup
	for _, e := range entries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			shutdownNBEntry(ctx, e)
		}()
	}
	wg.Wait()
}

func shutdownNBEntry(ctx context.Context, e *nbEntry) {
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := e.srv.Shutdown(sctx); err != nil {
		_ = e.srv.Close()
	}
	select {
	case <-e.done:
	case <-time.After(3 * time.Second):
	}
}

// consoleOrigin is the origin of the console page that frames the notebook.
func (a *app) consoleOrigin(r *http.Request) string {
	scheme := "http"
	if a.isSecure(r) {
		scheme = "https"
	}
	return safeOrigin(scheme + "://" + r.Host)
}

// ticketURL mints the single-use ticket that opens (mode, name) for sess and
// returns the iframe address and origin on the notebook origin.
func (a *app) ticketURL(r *http.Request, sess session, mode, name string) (src, origin string) {
	origin = a.nbOriginFor(r, name)
	if origin == "" {
		return "", ""
	}
	host := ""
	if a.nbPerOriginActive() {
		host = originHost(origin)
	}
	now := a.store.now()
	t := a.store.sealGrant(grant{
		Purpose: nbTicket, ID: randomToken(), Sid: sess.id, User: sess.who.User, Role: sess.who.Role,
		Name: name, Mode: mode, Host: host, Anc: a.consoleOrigin(r), Exp: now.Add(ticketTTL).Unix(), SessExp: sess.expires.Unix(),
	})
	return origin + "/nb-auth?t=" + url.QueryEscape(t), origin
}

// nbRoutes is the handler of the notebook origin: the ticket exchange and the
// proxy, nothing else.
func (a *app) nbRoutes() http.Handler {
	return a.nbRoutesFor("")
}

// nbRoutesFor builds a notebook-origin handler pinned to onlyName (when non-empty).
func (a *app) nbRoutesFor(onlyName string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /nb-auth", a.nbAuthFor(onlyName))
	mux.HandleFunc("/nb/{mode}/{name}/", a.notebookProxyFor(onlyName))
	return nbHeaders(mux)
}

func nbRejectNotFound(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	http.NotFound(w, r)
}

func (a *app) nbHostAllowed(r *http.Request, name string) bool {
	if a.cfg.nbURLPerName {
		return strings.EqualFold(r.Host, originHost(nbURLFromTemplate(a.cfg.nbURL, name)))
	}
	return true
}

func nbGrantHostMatches(r *http.Request, g grant) bool {
	return g.Host == "" || strings.EqualFold(r.Host, g.Host)
}

// nbHeaders: the notebook origin serves marimo under its own policy (set by the
// proxy, which knows who may frame it); everything else is locked down.
func nbHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "same-origin")
		if !isNBPath(r.URL.Path) {
			h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
			h.Set("Cache-Control", "no-store")
			h.Set("Referrer-Policy", "no-referrer")
		}
		next.ServeHTTP(w, r)
	})
}

// nbAuth redeems a ticket: once, within its TTL, for a console session that is
// still logged in. It sets the notebook cookie and redirects to the notebook.
func (a *app) nbAuth(w http.ResponseWriter, r *http.Request) {
	a.nbAuthFor("")(w, r)
}

func (a *app) nbAuthFor(onlyName string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		now := a.store.now()
		g, ok := a.store.openGrant(nbTicket, r.URL.Query().Get("t"))
		exp := time.Unix(g.Exp, 0)
		if !ok || !now.Before(exp) || !now.Before(time.Unix(g.SessExp, 0)) || exp.After(now.Add(ticketTTL+time.Second)) || a.store.revoked(g.Sid) ||
			(g.Mode != contract.NotebookEdit && g.Mode != contract.NotebookRun) || g.Name == "" || strings.ContainsAny(g.Name, "/\\?#") {
			http.Error(w, "invalid or expired ticket: open the notebook again from Duct", http.StatusForbidden)
			return
		}
		if (onlyName != "" && g.Name != onlyName) || !nbGrantHostMatches(r, g) || !a.nbHostAllowed(r, g.Name) {
			http.Error(w, "ticket is for a different notebook origin", http.StatusForbidden)
			return
		}
		if !a.tickets.redeem(g.ID, exp, now) {
			http.Error(w, "ticket already used: open the notebook again from Duct", http.StatusForbidden)
			return
		}
		// The cookie dies with the console session: its absolute timeout is the session's.
		c := grant{Purpose: nbGrant, Sid: g.Sid, User: g.User, Role: g.Role, Name: g.Name, Mode: g.Mode, Host: g.Host, Anc: g.Anc, SessExp: g.SessExp, Seen: now.Unix()}
		a.setNBCookie(w, r, c)
		http.Redirect(w, r, nbBasePath(g.Mode, g.Name), http.StatusSeeOther)
	}
}

func nbBasePath(mode, name string) string { return "/nb/" + mode + "/" + url.PathEscape(name) + "/" }

func (a *app) setNBCookie(w http.ResponseWriter, r *http.Request, c grant) {
	maxAge := max(1, int(time.Until(time.Unix(c.SessExp, 0)).Seconds()))
	http.SetCookie(w, &http.Cookie{
		Name: nbCookie, Value: a.store.sealGrant(c), Path: nbBasePath(c.Mode, c.Name), MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: a.isSecure(r),
	})
}
