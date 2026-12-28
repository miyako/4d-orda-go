package orda

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type vectors struct {
	Bind []struct {
		Name, Filter, Query string
		Params              any
	}
	BindErrors []struct {
		Name, Filter string
		Params       any
	} `json:"bind_errors"`
	EntityPath []struct {
		Name, Style, Dataclass, Path string
		Key                          any
	} `json:"entity_path"`
	DecodeDate []struct{ In, Out *string } `json:"decode_date"`
	EncodeDate []struct{ In, Out string }  `json:"encode_date"`
	Errors     []struct {
		Name   string
		Status int
		Body   any
		Raises string
	}
}

func same(t *testing.T, what string, want, got any) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Errorf("%s:\n want %#v\n  got %#v", what, want, got)
	}
}

func fails(t *testing.T, what string, err, kind error) {
	t.Helper()
	if !errors.Is(err, kind) {
		t.Errorf("%s: want %v, got %v", what, kind, err)
	}
}

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func TestVectors(t *testing.T) {
	data := must(os.ReadFile("testdata/spec/vectors.json"))(t)
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v vectors
	if err := dec.Decode(&v); err != nil {
		t.Fatal(err)
	}
	for _, c := range v.Bind {
		same(t, c.Name, c.Query, must(bind(c.Filter, c.Params))(t))
	}
	for _, c := range v.BindErrors {
		_, err := bind(c.Filter, c.Params)
		fails(t, c.Name, err, ErrUsage)
	}
	for _, c := range v.EntityPath {
		same(t, c.Name, c.Path, entityPath(c.Dataclass, keyText(c.Key), c.Style == "bracket"))
	}
	for _, c := range v.DecodeDate {
		if c.In == nil {
			continue
		}
		d, ok := decodeDate(*c.In)
		if same(t, "decode "+*c.In, c.Out != nil, ok); ok && c.Out != nil {
			same(t, "decode "+*c.In, *c.Out, d.String())
		}
	}
	for _, c := range v.EncodeDate {
		d, _ := decodeDate(c.In)
		same(t, "encode "+c.In, c.Out, d.wire())
	}
	kinds := map[string]error{"ServerError": ErrServer, "StaleEntityError": ErrStale, "LockedError": ErrLocked, "AuthError": ErrAuth, "NoLicenseError": ErrNoLicense}
	for _, c := range v.Errors {
		err := check(c.Status, c.Body)
		if c.Raises == "" {
			same(t, c.Name, nil, err)
			continue
		}
		var e *Error
		if !errors.As(err, &e) || e.kind != kinds[c.Raises] {
			t.Errorf("%s: want %s, got %v", c.Name, c.Raises, err)
		}
	}
}

var login = map[string]any{"name": "Henry", "password": "123"}

type mock struct {
	t   *testing.T
	url string
}

func (m mock) control(what string) (state struct{ Seats, Sets, Requests int }) {
	m.t.Helper()
	resp := must(http.Get(m.url + "/mock/" + what))(m.t)
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		m.t.Fatal(err)
	}
	return state
}

func (m mock) open(o Options) *DB {
	m.t.Helper()
	return must(Open(context.Background(), m.url, o))(m.t)
}

// live runs a test against a current and an older mock server.
func live(t *testing.T, f func(t *testing.T, ctx context.Context, m mock, db *DB)) {
	for _, flags := range [][]string{nil, {"--legacy"}} {
		t.Run("server"+strings.Join(flags, ""), func(t *testing.T) {
			cmd := exec.Command("python3", append([]string{"testdata/spec/mock4d.py", "0"}, flags...)...)
			out := must(cmd.StdoutPipe())(t)
			if err := cmd.Start(); err != nil {
				t.Skip("python3 is needed for the mock server: ", err)
			}
			t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
			line := must(bufio.NewReader(out).ReadString('\n'))(t)
			m := mock{t, strings.TrimSpace(line[strings.Index(line, "http"):])}
			f(t, context.Background(), m, m.open(Options{Credentials: login}))
		})
	}
}

func ids(t *testing.T, rows *Rows, err error) []int64 {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	out := []int64{}
	for row, err := range rows.All() {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, row.Int("ID"))
	}
	return out
}

func span(from, to int64) []int64 {
	step := int64(1)
	if to < from {
		step = -1
	}
	out := []int64{from}
	for from != to {
		from += step
		out = append(out, from)
	}
	return out
}

func TestReading(t *testing.T) {
	live(t, func(t *testing.T, ctx context.Context, m mock, db *DB) {
		rows := must(db.Query(ctx, "Employee", Query{Where: "salary > :min", Params: P{"min": 2000}, Page: 10, Order: "salary desc",
			Columns: []string{"ID", "lastName", "employer.name", "hired"}}))(t)
		same(t, "count", 23, rows.Count())
		rows.Next()
		same(t, "first row", map[string]any{"ID": int64(25), "lastName": "Smith", "employer.name": "Globex", "hired": Date{2020, 2, 25}}, rows.Row().Values)
		same(t, "other pages", span(24, 3), ids(t, rows, nil))
		same(t, "set released", 0, m.control("state").Sets)

		rows, err := db.Query(ctx, "Employee", Query{Order: "ID", Limit: 10, Offset: 3, Page: 4})
		same(t, "limit and offset", span(4, 13), ids(t, rows, err))
		rows = must(db.Query(ctx, "Employee", Query{Page: 3}))(t)
		rows.Next()
		rows.Close()
		same(t, "early close", 0, m.control("state").Sets)
		same(t, "after close", false, rows.Next())

		for _, n := range []string{"O'Reilly", `Quote"d`, "Élan", `Back\`} {
			rows = must(db.Query(ctx, "Employee", Query{Where: "lastName = :1", Params: []any{n}, Limit: 1}))(t)
			rows.Next()
			same(t, "awkward value", n, rows.Row().Text("lastName"))
		}
		same(t, "wildcard", 25, must(db.Query(ctx, "Employee", Query{Where: "email = :1", Params: []any{"@"}}))(t).Count())
		same(t, "exact", 0, must(db.Query(ctx, "Employee", Query{Where: "email === :1", Params: []any{"@"}}))(t).Count())
		rows, err = db.Query(ctx, "Employee", Query{Where: "hired = :d", Params: P{"d": Date{2020, 2, 7}}})
		same(t, "date parameter", []int64{7}, ids(t, rows, err))

		row := must(db.Get(ctx, "Employee", "1"))(t)
		same(t, "unfetched relation", Ref{"Company", "2"}, row.Values["employer"])
		same(t, "null", true, row.IsNull("photo"))
		same(t, "whole relation", "Globex", must(db.Get(ctx, "Employee", "1", "employer.*"))(t).Values["employer"].(*Row).Text("name"))
		same(t, "1->N values", 12, len(must(db.Get(ctx, "Company", "1", "staff.lastName"))(t).Values["staff.lastName"].([]any)))
		same(t, "dates across a 1->N relation", Date{2020, 2, 2}, must(db.Get(ctx, "Company", "1", "staff.hired"))(t).Values["staff.hired"].([]any)[0])
		_, isDeferred := must(db.Get(ctx, "Company", "1"))(t).Values["staff"].(Deferred)
		same(t, "deferred", true, isDeferred)

		same(t, "compute", json.Number("6000"), must(db.Compute(ctx, "Employee", "salary", "sum", "salary <= :1", []any{3000}))(t))
		same(t, "distinct", []any{"Acme", "Globex"}, must(db.Distinct(ctx, "Company", "name", "", nil, 0))(t))
		_, path, err := db.Explain(ctx, "Employee", "salary > :1", []any{1000})
		if err != nil || path == nil {
			t.Error("explain:", path, err)
		}
		_, err = db.Query(ctx, "Employee", Query{Where: "nope = 1"})
		fails(t, "bad filter", err, ErrServer)
		_, err = db.Query(ctx, "Emp/loyee", Query{})
		fails(t, "bad name", err, ErrUsage)
		_, err = db.Query(ctx, "Employee", Query{Order: "ID;x"})
		fails(t, "bad order", err, ErrUsage)
		stop, cancel := context.WithCancel(ctx)
		cancel()
		_, err = db.Query(stop, "Employee", Query{})
		fails(t, "cancelled", err, context.Canceled)
		fails(t, "cancelled", err, ErrNetwork)
	})
}

func TestWriting(t *testing.T) {
	live(t, func(t *testing.T, ctx context.Context, m mock, db *DB) {
		row := must(db.Insert(ctx, "Employee", map[string]any{"lastName": "New", "hired": Date{2026, 12, 26}, "employer": Ref{"Company", "1"}}))(t)
		same(t, "date", Date{2026, 12, 26}, row.Date("hired"))
		same(t, "relation", Ref{"Company", "1"}, row.Values["employer"])
		newer := must(db.Update(ctx, row, map[string]any{"lastName": "Newer"}))(t)
		_, err := db.Update(ctx, row, map[string]any{"lastName": "Lost"})
		fails(t, "stale", err, ErrStale)
		fails(t, "stale is a server error", err, ErrServer)
		if err := db.Delete(ctx, newer); err != nil {
			t.Error(err)
		}
		_, err = db.Insert(ctx, "Employee", map[string]any{"nope": 1})
		fails(t, "unknown attribute", err, ErrUsage)

		one := must(db.Get(ctx, "Employee", "1"))(t)
		_, err = db.SaveMany(ctx, "Employee", []Change{{one, map[string]any{"salary": 9}}, {newer, map[string]any{"salary": 9}}}, true)
		fails(t, "atomic", err, ErrServer)
		same(t, "rolled back", 1000.0, must(db.Get(ctx, "Employee", "1"))(t).Float("salary"))
		same(t, "save many", 2, len(must(db.SaveMany(ctx, "Employee", []Change{{one, map[string]any{"salary": 1000}}, {nil, map[string]any{"lastName": "Extra"}}}, true))(t)))
		one = must(db.Get(ctx, "Employee", "1"))(t)
		same(t, "64-bit", int64(math.MaxInt64), must(db.Update(ctx, one, map[string]any{"badge": int64(math.MaxInt64)}))(t).Int("badge"))
		same(t, "64-bit parameter", 1, must(db.Query(ctx, "Employee", Query{Where: "badge = :1", Params: []any{9007199254740995}}))(t).Count())
		if err := db.DeleteWhere(ctx, "Employee", "salary > :1", []any{20000}); err != nil {
			t.Error(err)
		}
		same(t, "delete where", 21, must(db.Query(ctx, "Employee", Query{}))(t).Count())
		fails(t, "empty filter", db.DeleteWhere(ctx, "Employee", " ", nil), ErrUsage)

		same(t, "dataclass function", json.Number("21"), must(db.Call(ctx, "Employee.headcount"))(t))
		same(t, "entity function", "Employee 1", must(db.CallRow(ctx, one, "describe"))(t))
		same(t, "row argument", []any{map[string]any{"__DATACLASS": "Employee", "__ENTITY": true, "__KEY": "1"}}, must(db.Call(ctx, "echo", one))(t))

		data := make([]byte, 300000)
		rand.Read(data)
		one = must(db.Get(ctx, "Employee", "1"))(t)
		source := bytes.NewReader(append([]byte("skip"), data...))
		source.Seek(4, io.SeekStart)
		m.control("expire") // the first upload is refused, and must be sent again whole
		one = must(db.Update(ctx, one, map[string]any{"photo": must(db.Upload(ctx, source, true))(t)}))(t)
		var got bytes.Buffer
		if err := db.Download(ctx, one.Values["photo"].(Deferred), &got); err != nil || !bytes.Equal(got.Bytes(), data) {
			t.Error("download:", got.Len(), err)
		}
		got.Reset()
		fails(t, "missing file", db.Download(ctx, Deferred{"/rest/Employee(999)/photo"}, &got), ErrServer)
		same(t, "no error page in the file", 0, got.Len())
	})
}

func TestSelections(t *testing.T) {
	live(t, func(t *testing.T, ctx context.Context, m mock, db *DB) {
		read := func(s *Selection) []int64 {
			t.Helper()
			rows, err := s.Rows(ctx, Query{Columns: []string{"ID"}, Page: 4})
			return ids(t, rows, err)
		}
		rich := must(db.Select(ctx, "Employee", Query{Where: "salary > :1", Params: []any{15000}, Order: "ID"}))(t)
		acme := must(db.Select(ctx, "Employee", Query{Where: "employer.name === :1", Params: []any{"Acme"}}))(t)
		same(t, "read", span(16, 25), read(rich))
		same(t, "read again", span(16, 25), read(rich))
		same(t, "intersection", []int64{16, 18, 20, 22, 24}, read(must(rich.Intersection(ctx, acme))(t)))
		same(t, "difference", []int64{17, 19, 21, 23, 25}, read(must(rich.Difference(ctx, acme))(t)))
		same(t, "union", 17, must(rich.Union(ctx, acme))(t).Count())
		poor := must(db.Select(ctx, "Employee", Query{Where: "salary < 3000"}))(t)
		same(t, "intersects", []bool{true, false}, []bool{must(rich.Intersects(ctx, acme))(t), must(rich.Intersects(ctx, poor))(t)})
		rows, err := must(rich.OrderBy(ctx, "ID desc"))(t).Rows(ctx, Query{Limit: 3, Offset: 2, Page: 2})
		same(t, "order, limit, offset", []int64{23, 22, 21}, ids(t, rows, err))
		same(t, "filter", []int64{16, 17}, read(must(rich.Filter(ctx, "ID <= :max", P{"max": 17}))(t)))
		same(t, "function", json.Number("10"), must(rich.Call(ctx, "headcount"))(t))
		same(t, "argument", []any{map[string]any{"__DATASET": rich.ID(), "__ENTITIES": true}}, must(db.Call(ctx, "echo", rich))(t))
		if err := db.Delete(ctx, must(db.Get(ctx, "Employee", "20"))(t)); err != nil {
			t.Error(err)
		}
		same(t, "deleted entity", []int{10, 9, 9}, []int{rich.Count(), len(read(rich)), must(rich.Clean(ctx))(t).Count()})
		before := m.control("state").Sets
		rich.Release(ctx)
		rich.Release(ctx)
		same(t, "released", before-1, m.control("state").Sets)
		_, err = rich.Rows(ctx, Query{})
		fails(t, "use after release", err, ErrUsage)
		_, err = acme.Union(ctx, must(db.Select(ctx, "Company", Query{}))(t))
		fails(t, "mixed dataclasses", err, ErrUsage)
	})
}

func TestSessions(t *testing.T) {
	live(t, func(t *testing.T, ctx context.Context, m mock, db *DB) {
		keep := &FileSession{filepath.Join(t.TempDir(), "s")}
		saved := func() int { f, _ := filepath.Glob(keep.Path + ".????????????????????????????????"); return len(f) }
		with := func(name, password string) *DB {
			return m.open(Options{Credentials: map[string]any{"name": name, "password": password}, Session: keep})
		}
		must(with("Henry", "123").Catalog(ctx))(t)
		same(t, "a guest read is not a login", 0, saved())
		for range 5 {
			must(with("Henry", "123").Get(ctx, "Employee", "1"))(t)
		}
		same(t, "one shared session", []int{1, 2}, []int{saved(), m.control("state").Seats})
		_, err := with("Henry", "wrong").Get(ctx, "Employee", "1")
		fails(t, "wrong password", err, ErrAuth)
		same(t, "a failed login leaves nothing", 1, saved())
		_, err = with("Alice", "123").Get(ctx, "Employee", "1")
		fails(t, "another user needs another seat", err, ErrNoLicense)

		row := must(db.Get(ctx, "Employee", "1"))(t)
		if err := db.Lock(ctx, row); err != nil {
			t.Error(err)
		}
		other := with("Henry", "123")
		_, err = other.Update(ctx, row, map[string]any{"salary": 5})
		fails(t, "locked", err, ErrLocked)
		m.control("expire")
		_, err = db.Get(ctx, "Employee", "1")
		fails(t, "lost locks are reported", err, ErrAuth)

		for _, shared := range []bool{true, false} { // goroutines: with and without a session file
			m.control("reset")
			dbs := make([]*DB, 12)
			one := m.open(Options{Credentials: login})
			for i := range dbs {
				if dbs[i] = one; shared {
					dbs[i] = with("Henry", "123")
				}
			}
			m.control("expire")
			var wg sync.WaitGroup
			for _, d := range dbs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := d.Get(ctx, "Employee", "1"); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			same(t, "one login for all", 1, m.control("state").Seats)
		}
		m.control("reset")
		last := with("Henry", "123")
		must(last.Get(ctx, "Employee", "1"))(t)
		if err := last.Logout(ctx); err != nil {
			t.Error(err)
		}
		same(t, "logout", 0, saved())
		bad := m.open(Options{Credentials: map[string]any{"name": "x", "password": "no"}})
		same(t, "login result", "Wrong password", bad.LoginResult())
	})
}

// The server drops a kept-alive connection without answering: a write must be sent once, and reported.
func TestLostWrites(t *testing.T) {
	ctx := context.Background()
	cmd := exec.Command("python3", "testdata/spec/drop.py")
	out := must(cmd.StdoutPipe())(t)
	var log bytes.Buffer
	cmd.Stderr = &log
	if err := cmd.Start(); err != nil {
		t.Skip("python3 is needed for the server: ", err)
	}
	stop := sync.OnceFunc(func() { cmd.Process.Kill(); cmd.Wait() })
	defer stop()
	port := strings.TrimSpace(must(bufio.NewReader(out).ReadString('\n'))(t))
	writes := []func(*DB) error{
		func(db *DB) error { _, err := db.Call(ctx, "write", 1); return err },
		func(db *DB) error { return db.Logout(ctx) },
		func(db *DB) error { _, err := db.UploadBytes(ctx, []byte("data"), false); return err },
	}
	for _, write := range writes {
		db := must(Open(ctx, "http://127.0.0.1:"+port, Options{}))(t)
		must(db.do(ctx, request{method: "GET", path: "$catalog/$all"}))(t) // leaves a connection open
		fails(t, "lost write", write(db), ErrNetwork)
		db.Close()
	}
	stop() // the log is complete once the process has ended
	same(t, "writes sent", len(writes), strings.Count(log.String(), "POST "))
}

func TestNetworkFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := Open(ctx, "http://127.0.0.1:1", Options{Credentials: login})
	fails(t, "no server", err, ErrNetwork)
	_, err = Open(ctx, "http://user:pass@host", Options{})
	fails(t, "credentials in the URL", err, ErrUsage)
}
