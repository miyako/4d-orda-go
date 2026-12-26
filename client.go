// Package orda queries and updates a 4D datastore over REST. Unofficial; not affiliated with 4D.
//
//	db, err := orda.Open(ctx, "https://host", orda.Options{
//		Credentials: map[string]any{"name": "Henry", "password": "..."},
//		Session:     &orda.FileSession{Path: "4d-session"},
//	})
//	rows, err := db.Query(ctx, "Employee", orda.Query{Where: "salary > :min", Params: orda.P{"min": 20000}})
//	defer rows.Close()
//	for rows.Next() {
//		fmt.Println(rows.Row().Text("lastName"))
//	}
//	err = rows.Err()
package orda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Options for Open. The zero value connects without logging in.
type Options struct {
	// Credentials is the argument given to the login function.
	// For Login "directory" it must hold "username" and "password".
	Credentials map[string]any
	// Login is the exposed datastore function to call; "authentify" if empty.
	// "directory" uses the deprecated $directory/login.
	Login string
	// Session shares one 4D session between processes. With it, login happens at the first request that
	// needs it, and only if no usable session is stored. Without it, Open logs in.
	Session *FileSession
	// HTTPClient replaces the default client, which has a 30 second timeout. Its cookie jar is not used.
	HTTPClient *http.Client
}

// DB is one 4D session. It is safe for use by several goroutines.
type DB struct {
	base, login string
	credentials map[string]any
	http        *http.Client
	store       *sessionFile

	renewing    sync.Mutex // held while logging in
	mu          sync.Mutex // guards the rest
	cookies     map[string]string
	saved       map[string]string
	locks       map[string]bool
	oldRelease  bool
	catalog     map[string]*Dataclass
	bracket     bool
	loginResult any
}

// Open connects to a 4D web server such as "https://host:443".
func Open(ctx context.Context, server string, o Options) (*DB, error) {
	u, err := url.Parse(server)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" {
		return nil, usage("the URL must look like https://host:port, without credentials in it")
	}
	db := &DB{base: strings.TrimRight(u.String(), "/") + "/rest/", login: o.Login, credentials: o.Credentials,
		cookies: map[string]string{}, locks: map[string]bool{}}
	if db.login == "" {
		db.login = "authentify"
	}
	client := http.Client{Timeout: 30 * time.Second}
	if o.HTTPClient != nil {
		client = *o.HTTPClient
	}
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	db.http = &client
	if o.Session == nil {
		if o.Credentials != nil {
			err = db.logIn(ctx)
		}
		return db, err
	}
	identity, err := marshal([]any{db.base, db.login, db.credentials}) // map keys are sorted
	if err != nil {
		return nil, err
	}
	if db.store, err = o.Session.open(string(identity)); err != nil {
		return nil, err
	}
	db.saved = db.store.load()
	maps.Copy(db.cookies, db.saved)
	return db, nil
}

// LoginResult is what the login function returned, or nil if a stored session was used. 4D has no
// standard "wrong password" reply, so check it yourself or expect ErrAuth from the first read.
func (db *DB) LoginResult() any { db.mu.Lock(); defer db.mu.Unlock(); return db.loginResult }

type request struct {
	method, path string
	query        []string
	body         any       // JSON, unless file is set
	file         io.Reader // raw upload
	size         int64
	header       map[string]string
	sink         io.Writer // where a successful raw reply goes
	noRetry      bool      // do not log in on 401; do not save the session
}

func (db *DB) cookieCopy() map[string]string {
	db.mu.Lock()
	defer db.mu.Unlock()
	return maps.Clone(db.cookies)
}

func (db *DB) send(ctx context.Context, r request) (int, any, error) {
	target := db.base + r.path
	if len(r.query) > 0 {
		target += "?" + strings.Join(r.query, "&")
	}
	var body io.Reader
	if r.file != nil {
		body = io.NopCloser(r.file) // so that net/http does not close the caller's file
	} else if r.body != nil {
		data, err := marshal(r.body)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, target, body)
	if err != nil {
		return 0, nil, usage("%v", err)
	}
	if r.file != nil {
		req.ContentLength = r.size
		req.Header.Set("Content-Type", "application/octet-stream")
	} else if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range r.header {
		req.Header[k] = []string{v} // 4D documents these names in lower case
	}
	sent := db.cookieCopy()
	for k, v := range sent {
		req.AddCookie(&http.Cookie{Name: k, Value: v})
	}
	fail := func(err error) (int, any, error) {
		return 0, nil, errors.Join(ErrNetwork, err)
	}
	resp, err := db.http.Do(req)
	if err != nil {
		return fail(err)
	}
	defer resp.Body.Close()
	db.mu.Lock()
	if maps.Equal(db.cookies, sent) { // else another goroutine has logged in meanwhile, and this is a late guest cookie
		for _, c := range resp.Cookies() {
			db.cookies[c.Name] = c.Value
		}
	}
	db.mu.Unlock()
	if r.sink != nil && resp.StatusCode == 200 {
		if _, err := io.Copy(r.sink, resp.Body); err != nil {
			return fail(err)
		}
		return 200, nil, nil
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fail(err)
	}
	var out any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if len(bytes.TrimSpace(data)) == 0 {
		out = map[string]any{}
	} else if dec.Decode(&out) != nil {
		out = string(data)
	}
	return resp.StatusCode, out, nil
}

func (db *DB) do(ctx context.Context, r request) (any, error) {
	var start int64
	seeker, _ := r.file.(io.Seeker)
	if seeker != nil {
		start, _ = seeker.Seek(0, io.SeekCurrent)
	}
	var used map[string]string
	try := func() (int, any, error) {
		if seeker != nil {
			if _, err := seeker.Seek(start, io.SeekStart); err != nil {
				return 0, nil, usage("cannot rewind the upload: %v", err)
			}
		}
		used = db.cookieCopy()
		status, out, err := db.send(ctx, r)
		// Save a session only after a request that a guest could not have made. A 401 hands out a guest
		// cookie, and $catalog answers guests too; neither proves that the login worked.
		if err == nil && status == 200 && db.store != nil && !r.noRetry && !strings.HasPrefix(r.path, "$catalog/$") {
			db.mu.Lock()
			if !maps.Equal(db.cookies, db.saved) {
				db.saved = maps.Clone(db.cookies)
				_ = db.store.save(db.saved) // only costs a login next time
			}
			db.mu.Unlock()
		}
		return status, out, err
	}
	status, out, err := try()
	if err == nil && status == 401 && !r.noRetry && db.credentials != nil {
		db.mu.Lock()
		held := len(db.locks) > 0
		clear(db.locks)
		db.mu.Unlock()
		if held {
			return nil, &Error{Message: "the 4D session ended and its record locks are gone", HTTPStatus: 401, Payload: out, kind: ErrAuth}
		}
		status, out, err = db.renew(ctx, used, try)
	}
	if err != nil {
		return nil, err
	}
	return out, check(status, out)
}

// renew gets a logged-in session, preferring one that another goroutine or process has just opened.
func (db *DB) renew(ctx context.Context, refused map[string]string, again func() (int, any, error)) (status int, out any, err error) {
	db.renewing.Lock()
	defer db.renewing.Unlock()
	work := func() error {
		db.mu.Lock()
		if db.store != nil {
			if shared := db.store.load(); len(shared) > 0 {
				db.cookies, db.saved = maps.Clone(shared), shared
			}
		}
		changed := !maps.Equal(db.cookies, refused)
		db.mu.Unlock()
		if changed {
			if status, out, err = again(); err != nil || status != 401 {
				return err
			}
		}
		if err = db.logIn(ctx); err != nil {
			return err
		}
		db.mu.Lock()
		db.saved = nil
		db.mu.Unlock()
		status, out, err = again()
		return err
	}
	if db.store != nil {
		err = exclusive(db.store.lock, work)
	} else {
		err = work()
	}
	return status, out, err
}

func (db *DB) logIn(ctx context.Context) error {
	r := request{method: "POST", noRetry: true}
	if db.login == "directory" {
		r.path = "$directory/login"
		r.header = map[string]string{"username-4D": str(db.credentials["username"]), "password-4D": str(db.credentials["password"])}
	} else {
		fn, err := name(db.login, "function", nameRe)
		if err != nil {
			return err
		}
		r.path, r.body = "$catalog/"+fn, []any{db.credentials}
	}
	out, err := db.do(ctx, r)
	if obj, ok := out.(map[string]any); ok && len(obj) == 1 {
		if v, ok := obj["result"]; ok {
			out = v
		}
	}
	db.mu.Lock()
	db.loginResult = out
	db.mu.Unlock()
	return err
}

// Logout ends the server session. Undocumented: it is the request 4D's own web client sends.
func (db *DB) Logout(ctx context.Context) error {
	_, err := db.do(ctx, request{method: "POST", path: "$infos", noRetry: true})
	db.mu.Lock()
	defer db.mu.Unlock()
	db.cookies, db.saved = map[string]string{}, nil
	if db.store != nil {
		removeFile(db.store.path)
	}
	return err
}

// Close drops idle connections. The server session stays open, for reuse, until it times out.
func (db *DB) Close() error { db.http.CloseIdleConnections(); return nil }

func q(parts ...string) []string {
	var out []string
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func num(prefix string, n int) string { return prefix + strconv.Itoa(n) }
