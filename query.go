package orda

import (
	"context"
	"iter"
	"strings"
	"time"
)

// Query says what to read. Only Where uses 4D's query syntax.
type Query struct {
	Where   string        // such as "salary > :min AND employer.name === :1"
	Params  any           // P for named placeholders, []any for :1, :2
	Columns []string      // such as "lastName", "employer.name", "employer.*"; all storage attributes if empty
	Order   string        // such as "lastName desc, ID"
	Limit   int           // 0 for no limit
	Offset  int           // entities to skip
	Page    int           // entities per request; 100 if 0
	Timeout time.Duration // how long the server keeps an unused result; 10 minutes if 0
}

func (x *Query) defaults() error {
	if x.Page == 0 {
		x.Page = 100
	}
	if x.Timeout == 0 {
		x.Timeout = 10 * time.Minute
	}
	if x.Page < 0 || x.Limit < 0 || x.Offset < 0 {
		return usage("Page, Limit and Offset must not be negative")
	}
	if x.Where == "" && x.Params != nil {
		return usage("values were bound but there is no filter")
	}
	return nil
}

// Rows is a forward-only cursor. Pages after the first come from an entity set held by the server, so the
// result does not shift while it is being read.
type Rows struct {
	db         *DB
	ctx        context.Context
	dataclass  string
	columns    []string
	attrs, set string
	owned      bool
	page       int
	next, end  int
	count      int
	buf        []map[string]any
	row        *Row
	err        error
}

// Query runs a filter. Close the Rows if you stop before the end.
func (db *DB) Query(ctx context.Context, dataclass string, x Query) (*Rows, error) {
	return db.rows(ctx, dataclass, x, nil)
}

func (db *DB) rows(ctx context.Context, dataclass string, x Query, from *Selection) (*Rows, error) {
	if err := x.defaults(); err != nil {
		return nil, err
	}
	path, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return nil, err
	}
	var filter, extra string
	if from != nil {
		if path, err = from.path(); err != nil {
			return nil, err
		}
	} else {
		extra = "$method=entityset&" + num("$timeout=", int(x.Timeout.Seconds()))
		if x.Where != "" {
			if filter, err = bind(x.Where, x.Params); err != nil {
				return nil, err
			}
		}
	}
	order, err := orderBy(x.Order)
	if err != nil {
		return nil, err
	}
	attrs, err := attributes(x.Columns)
	if err != nil {
		return nil, err
	}
	r := &Rows{db: db, ctx: ctx, dataclass: dataclass, columns: x.Columns, attrs: attrs, page: x.Page, owned: from == nil}
	size := x.Page
	if x.Limit > 0 {
		size = min(size, x.Limit)
	}
	out, err := db.do(ctx, request{method: "GET", path: path, query: q(filter, order, attrs, extra, num("$skip=", x.Offset), num("$top=", size))})
	if err != nil {
		return nil, err
	}
	body, _ := out.(map[string]any)
	if from != nil {
		r.set = from.id
	} else {
		r.set = setID(body)
	}
	r.count = int(integer(body["__COUNT"]))
	r.next, r.end = x.Offset, r.count
	if x.Limit > 0 {
		r.end = min(r.end, x.Offset+x.Limit)
	}
	r.take(body, size)
	return r, nil
}

func (r *Rows) take(body map[string]any, asked int) {
	raw, _ := body["__ENTITIES"].([]any)
	if len(raw) > 0 {
		r.next += len(raw)
	} else {
		r.next = r.end
	}
	for _, e := range objects(raw) { // entities deleted since the set was built come back null
		if e["__KEY"] != nil {
			r.buf = append(r.buf, e)
		}
	}
	if r.next >= r.end {
		r.release()
	}
}

// Next moves to the next row. It returns false at the end or on an error; check Err.
func (r *Rows) Next() bool {
	for len(r.buf) == 0 {
		if r.err != nil || r.next >= r.end {
			r.row = nil
			return false
		}
		if r.set == "" {
			r.err = usage("the server did not return an entity set; use Limit and Page")
			continue
		}
		size := min(r.page, r.end-r.next)
		out, err := r.db.do(r.ctx, request{method: "GET", path: pct(r.dataclass) + "/$entityset/" + r.set,
			query: q(r.attrs, num("$skip=", r.next), num("$top=", size))})
		if err != nil {
			r.err = err
			r.release()
			continue
		}
		body, _ := out.(map[string]any)
		r.take(body, size)
	}
	raw := r.buf[0]
	r.buf = r.buf[1:]
	r.row, r.err = r.db.row(r.ctx, r.dataclass, raw, r.columns)
	return r.err == nil
}

// Row returns the current row.
func (r *Rows) Row() *Row { return r.row }

// Err returns the error that stopped Next, if any.
func (r *Rows) Err() error { return r.err }

// Count is the number of matching entities, whatever the Limit.
func (r *Rows) Count() int { return r.count }

// All iterates over the remaining rows and then closes the cursor.
func (r *Rows) All() iter.Seq2[*Row, error] {
	return func(yield func(*Row, error) bool) {
		defer r.Close()
		for r.Next() {
			if !yield(r.row, nil) {
				return
			}
		}
		if r.err != nil {
			yield(nil, r.err)
		}
	}
}

// Collect reads the remaining rows into a slice and closes the cursor.
func (r *Rows) Collect() ([]*Row, error) {
	defer r.Close()
	var out []*Row
	for r.Next() {
		out = append(out, r.row)
	}
	return out, r.err
}

func (r *Rows) release() {
	if r.set != "" && r.owned {
		r.db.releaseSet(r.ctx, pct(r.dataclass), r.set)
	}
	r.set = ""
}

// Close releases the result on the server. It is safe to call more than once.
func (r *Rows) Close() error { r.release(); r.buf, r.next = nil, r.end; return nil }

func setID(body map[string]any) string {
	uri, _, _ := strings.Cut(str(body["__ENTITYSET"]), "?")
	uri = strings.TrimRight(uri, "/")
	return uri[strings.LastIndex(uri, "/")+1:]
}

// releaseSet is cleanup only: a set that is not released expires by itself.
func (db *DB) releaseSet(ctx context.Context, class, id string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	db.mu.Lock()
	old := db.oldRelease
	db.mu.Unlock()
	if !old {
		_, err := db.do(ctx, request{method: "POST", path: class + "/$entityset/$release", body: []string{id}, noRetry: true})
		if _, refused := err.(*Error); !refused {
			return
		}
		db.mu.Lock()
		db.oldRelease = true // $release was added in 4D 21 R4
		db.mu.Unlock()
	}
	_, _ = db.do(ctx, request{method: "GET", path: class + "/$entityset/" + id, query: q("$method=release"), noRetry: true})
}

// Selection is a result held on the server, to be read, narrowed, sorted and combined many times.
// Every operation returns a new Selection and leaves this one as it was. Release each of them: it holds
// server memory until it has been unused for Query.Timeout.
type Selection struct {
	db        *DB
	Dataclass string
	id        string
	count     int
	timeout   time.Duration
}

// Select keeps a result on the server. Columns, Limit, Offset and Page of the Query are not used.
func (db *DB) Select(ctx context.Context, dataclass string, x Query) (*Selection, error) {
	if err := x.defaults(); err != nil {
		return nil, err
	}
	path, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return nil, err
	}
	var filter string
	if x.Where != "" {
		if filter, err = bind(x.Where, x.Params); err != nil {
			return nil, err
		}
	}
	order, err := orderBy(x.Order)
	if err != nil {
		return nil, err
	}
	return db.newSelection(ctx, dataclass, path, x.Timeout, filter, order)
}

func (db *DB) newSelection(ctx context.Context, dataclass, path string, timeout time.Duration, query ...string) (*Selection, error) {
	out, err := db.do(ctx, request{method: "GET", path: path,
		query: append(q(query...), "$method=entityset", num("$timeout=", int(timeout.Seconds())), "$skip=0", "$top=1")})
	if err != nil {
		return nil, err
	}
	body, _ := out.(map[string]any)
	s := &Selection{db: db, Dataclass: dataclass, id: setID(body), count: int(integer(body["__COUNT"])), timeout: timeout}
	if s.id == "" {
		return nil, usage("the server did not return an entity set")
	}
	return s, nil
}

func (s *Selection) path() (string, error) {
	if s.id == "" {
		return "", usage("this selection has been released")
	}
	return pct(s.Dataclass) + "/$entityset/" + s.id, nil
}

func (s *Selection) derive(ctx context.Context, query string, err error) (*Selection, error) {
	path, gone := s.path()
	if gone != nil {
		return nil, gone
	}
	if err != nil {
		return nil, err
	}
	return s.db.newSelection(ctx, s.Dataclass, path, s.timeout, query)
}

// ID is the entity set's id on the server; empty once released.
func (s *Selection) ID() string { return s.id }

// Count is the number of entities when the selection was made. It includes any deleted since; see Clean.
func (s *Selection) Count() int { return s.count }

// Filter keeps the entities that also match where.
func (s *Selection) Filter(ctx context.Context, where string, params any) (*Selection, error) {
	f, err := bind(where, params)
	return s.derive(ctx, f, err)
}

// OrderBy sorts, for example by "lastName desc, ID".
func (s *Selection) OrderBy(ctx context.Context, order string) (*Selection, error) {
	o, err := orderBy(order)
	return s.derive(ctx, o, err)
}

// Clean leaves out the entities deleted since the selection was made.
func (s *Selection) Clean(ctx context.Context) (*Selection, error) {
	return s.derive(ctx, "$clean=true", nil)
}

func (s *Selection) with(operator string, other *Selection) (string, error) {
	if _, err := other.path(); err != nil {
		return "", err
	}
	if other.db != s.db || other.Dataclass != s.Dataclass {
		return "", usage("both selections must come from this connection and from %s", s.Dataclass)
	}
	return "$logicOperator=" + operator + "&$otherCollection=" + other.id, nil
}

func (s *Selection) combine(ctx context.Context, operator string, other *Selection) (*Selection, error) {
	c, err := s.with(operator, other)
	return s.derive(ctx, c, err)
}

func (s *Selection) Intersection(ctx context.Context, other *Selection) (*Selection, error) {
	return s.combine(ctx, "AND", other)
}
func (s *Selection) Union(ctx context.Context, other *Selection) (*Selection, error) {
	return s.combine(ctx, "OR", other)
}
func (s *Selection) Difference(ctx context.Context, other *Selection) (*Selection, error) {
	return s.combine(ctx, "EXCEPT", other)
}

// Intersects reports whether both hold at least one common entity. It creates nothing on the server.
func (s *Selection) Intersects(ctx context.Context, other *Selection) (bool, error) {
	path, err := s.path()
	if err != nil {
		return false, err
	}
	c, err := s.with("INTERSECT", other)
	if err != nil {
		return false, err
	}
	out, err := s.db.do(ctx, request{method: "GET", path: path, query: q(c)})
	if obj, ok := out.(map[string]any); ok {
		out = obj["result"]
	}
	b, _ := out.(bool)
	return b, err
}

// Rows reads the selection in its own order. Only Columns, Limit, Offset and Page of the Query are used.
func (s *Selection) Rows(ctx context.Context, x Query) (*Rows, error) {
	x.Where, x.Params, x.Order = "", nil, ""
	return s.db.rows(ctx, s.Dataclass, x, s)
}

// Release frees the selection on the server. It is safe to call more than once.
func (s *Selection) Release(ctx context.Context) {
	if s.id != "" {
		s.db.releaseSet(ctx, pct(s.Dataclass), s.id)
		s.id = ""
	}
}
