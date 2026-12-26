package orda

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
)

// Get reads one entity by primary key.
func (db *DB) Get(ctx context.Context, dataclass, key string, columns ...string) (*Row, error) {
	path, err := db.entity(ctx, dataclass, key)
	if err != nil {
		return nil, err
	}
	attrs, err := attributes(columns)
	if err != nil {
		return nil, err
	}
	out, err := db.do(ctx, request{method: "GET", path: path, query: q(attrs)})
	if err != nil {
		return nil, err
	}
	return db.row(ctx, dataclass, out, columns)
}

func (db *DB) onAttribute(ctx context.Context, dataclass, attr string, query ...string) (any, error) {
	path, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return nil, err
	}
	a, err := name(attr, "attribute", attrRe)
	if err != nil {
		return nil, err
	}
	return db.do(ctx, request{method: "GET", path: path + "/" + a, query: q(query...)})
}

func optionalBind(where string, params any) (string, error) {
	if where == "" {
		if params != nil {
			return "", usage("values were bound but there is no filter")
		}
		return "", nil
	}
	return bind(where, params)
}

// Compute runs "sum", "average", "min", "max" or "count" on one attribute. where may be empty.
// The result is a json.Number for numbers, and otherwise a string or nil.
func (db *DB) Compute(ctx context.Context, dataclass, attr, function, where string, params any) (any, error) {
	if !strings.Contains(" sum average min max count ", " "+function+" ") {
		return nil, usage("unknown function %q", function)
	}
	filter, err := optionalBind(where, params)
	if err != nil {
		return nil, err
	}
	return db.onAttribute(ctx, dataclass, attr, "$compute="+function, filter)
}

// Distinct returns the different values of one attribute. limit 0 leaves 4D's default.
func (db *DB) Distinct(ctx context.Context, dataclass, attr, where string, params any, limit int) ([]any, error) {
	filter, err := optionalBind(where, params)
	if err != nil {
		return nil, err
	}
	top := ""
	if limit > 0 {
		top = num("$top=", limit)
	}
	out, err := db.onAttribute(ctx, dataclass, attr, "$distinct=true", filter, top)
	list, _ := out.([]any)
	return list, err
}

// Explain runs a filter and returns the plan as given and the path as executed, with times and counts.
func (db *DB) Explain(ctx context.Context, dataclass, where string, params any) (plan, path any, err error) {
	class, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return nil, nil, err
	}
	filter, err := bind(where, params)
	if err != nil {
		return nil, nil, err
	}
	out, err := db.do(ctx, request{method: "GET", path: class, query: q(filter, "$queryplan=true", "$querypath=true", "$top=1")})
	body, _ := out.(map[string]any)
	return body["__queryPlan"], body["__queryPath"], err
}

// Change is one item of SaveMany: an insert, or an update if Row is set.
type Change struct {
	Row    *Row
	Values map[string]any
}

func (db *DB) change(ctx context.Context, dataclass string, c Change) (map[string]any, error) {
	item, err := db.encode(ctx, dataclass, c.Values)
	if err != nil {
		return nil, err
	}
	if c.Row != nil {
		if c.Row.Key == "" || c.Row.Dataclass != dataclass {
			return nil, usage("the row to update must have been read from %s", dataclass)
		}
		item["__KEY"], item["__STAMP"] = c.Row.Key, c.Row.Stamp
	}
	return item, nil
}

func (db *DB) save(ctx context.Context, dataclass string, body any, query ...string) (any, error) {
	path, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return nil, err
	}
	return db.do(ctx, request{method: "POST", path: path, query: append([]string{"$method=update"}, q(query...)...), body: body})
}

func (db *DB) saveOne(ctx context.Context, dataclass string, c Change) (*Row, error) {
	item, err := db.change(ctx, dataclass, c)
	if err != nil {
		return nil, err
	}
	out, err := db.save(ctx, dataclass, item)
	if err != nil {
		return nil, err
	}
	return db.row(ctx, dataclass, out, nil)
}

// Insert creates an entity and returns it as saved.
func (db *DB) Insert(ctx context.Context, dataclass string, values map[string]any) (*Row, error) {
	return db.saveOne(ctx, dataclass, Change{Values: values})
}

// Update saves changes to a row read earlier. It fails with ErrStale if someone changed it since.
func (db *DB) Update(ctx context.Context, row *Row, values map[string]any) (*Row, error) {
	return db.saveOne(ctx, row.Dataclass, Change{Row: row, Values: values})
}

// SaveMany inserts and updates entities of one dataclass in one request. If atomic, all or none are saved.
// Otherwise an error does not mean that nothing was saved; look at Error.Payload.
func (db *DB) SaveMany(ctx context.Context, dataclass string, changes []Change, atomic bool) ([]*Row, error) {
	if len(changes) == 0 {
		return nil, nil
	}
	body := make([]any, len(changes))
	for i, c := range changes {
		var err error
		if body[i], err = db.change(ctx, dataclass, c); err != nil {
			return nil, err
		}
	}
	option := ""
	if atomic {
		option = "$atomic=true"
	}
	out, err := db.save(ctx, dataclass, body, option)
	if err != nil {
		return nil, err
	}
	list, ok := out.([]any)
	if obj, isObj := out.(map[string]any); !ok && isObj {
		if list, ok = obj["__ENTITIES"].([]any); !ok {
			list = []any{obj}
		}
	}
	rows := make([]*Row, len(list))
	for i := range list {
		if rows[i], err = db.row(ctx, dataclass, list[i], nil); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (db *DB) onRow(ctx context.Context, method string, row *Row, query string) error {
	path, err := db.entity(ctx, row.Dataclass, row.Key)
	if err == nil {
		_, err = db.do(ctx, request{method: method, path: path, query: q(query)})
	}
	return err
}

// Delete removes one entity.
func (db *DB) Delete(ctx context.Context, row *Row) error {
	return db.onRow(ctx, "POST", row, "$method=delete")
}

// DeleteWhere removes every entity that matches. The filter must not be empty.
func (db *DB) DeleteWhere(ctx context.Context, dataclass, where string, params any) error {
	if strings.TrimSpace(where) == "" {
		return usage("DeleteWhere needs a filter")
	}
	path, err := name(dataclass, "dataclass", nameRe)
	if err != nil {
		return err
	}
	filter, err := bind(where, params)
	if err == nil {
		_, err = db.do(ctx, request{method: "POST", path: path, query: q(filter, "$method=delete")})
	}
	return err
}

// Lock locks an entity for other sessions and 4D processes until Unlock or the end of the session.
func (db *DB) Lock(ctx context.Context, row *Row) error {
	err := db.onRow(ctx, "GET", row, "$lock=true")
	if err == nil {
		db.mu.Lock()
		db.locks[row.Dataclass+" "+row.Key] = true
		db.mu.Unlock()
	}
	return err
}

func (db *DB) Unlock(ctx context.Context, row *Row) error {
	err := db.onRow(ctx, "GET", row, "$lock=false")
	if err == nil {
		db.mu.Lock()
		delete(db.locks, row.Dataclass+" "+row.Key)
		db.mu.Unlock()
	}
	return err
}

// Uploaded names a file held by the server, to be saved into an image or BLOB attribute.
type Uploaded struct {
	ID string `json:"ID"`
}

// Upload streams data from its current position to the end.
func (db *DB) Upload(ctx context.Context, data io.ReadSeeker, image bool) (Uploaded, error) {
	start, err := data.Seek(0, io.SeekCurrent)
	if err != nil {
		return Uploaded{}, usage("%v", err)
	}
	end, err := data.Seek(0, io.SeekEnd)
	if err != nil {
		return Uploaded{}, usage("%v", err)
	}
	if _, err = data.Seek(start, io.SeekStart); err != nil {
		return Uploaded{}, usage("%v", err)
	}
	kind := "$binary=true"
	if image {
		kind = "$rawPict=true"
	}
	out, err := db.do(ctx, request{method: "POST", path: "$upload", query: q(kind), file: data, size: end - start})
	obj, _ := out.(map[string]any)
	return Uploaded{str(obj["ID"])}, err
}

// UploadBytes is Upload for data already in memory.
func (db *DB) UploadBytes(ctx context.Context, data []byte, image bool) (Uploaded, error) {
	return db.Upload(ctx, bytes.NewReader(data), image)
}

// Download streams an image or BLOB into w. Nothing is written if the server reports an error.
func (db *DB) Download(ctx context.Context, d Deferred, w io.Writer) error {
	_, path, ok := strings.Cut(d.URI, "/rest/")
	if !ok {
		return usage("unexpected URI %q", d.URI)
	}
	path, query, _ := strings.Cut(path, "?")
	_, err := db.do(ctx, request{method: "GET", path: path, query: q(query), sink: w})
	return err
}

// Call runs an exposed function: "fn" on the datastore, "Class.fn" on a dataclass or its whole selection.
// An entity comes back as *Row; anything else as decoded JSON, in which numbers are json.Number.
// *Row and *Selection can be passed as arguments.
func (db *DB) Call(ctx context.Context, function string, args ...any) (any, error) {
	class, fn, ok := strings.Cut(function, ".")
	if !ok {
		return db.invoke(ctx, "$catalog/", function, "", args)
	}
	path, err := name(class, "dataclass", nameRe)
	if err != nil {
		return nil, err
	}
	return db.invoke(ctx, path+"/", fn, "", args)
}

// CallSingleton runs an exposed function of a shared singleton.
func (db *DB) CallSingleton(ctx context.Context, class, function string, args ...any) (any, error) {
	path, err := name(class, "singleton", nameRe)
	if err != nil {
		return nil, err
	}
	return db.invoke(ctx, "$singleton/"+path+"/", function, "", args)
}

// CallRow runs an exposed function of an entity.
func (db *DB) CallRow(ctx context.Context, row *Row, function string, args ...any) (any, error) {
	path, err := db.entity(ctx, row.Dataclass, row.Key)
	if err != nil {
		return nil, err
	}
	return db.invoke(ctx, path+"/", function, "", args)
}

// Call runs an exposed function of the selection's class on this selection.
func (s *Selection) Call(ctx context.Context, function string, args ...any) (any, error) {
	if _, err := s.path(); err != nil {
		return nil, err
	}
	return s.db.invoke(ctx, pct(s.Dataclass)+"/", function, "/$entityset/"+s.id, args)
}

func (db *DB) invoke(ctx context.Context, prefix, function, suffix string, args []any) (any, error) {
	fn, err := name(function, "function", nameRe)
	if err != nil {
		return nil, err
	}
	body := make([]any, len(args))
	for i, a := range args {
		switch x := a.(type) {
		case *Row:
			a = map[string]any{"__DATACLASS": x.Dataclass, "__ENTITY": true, "__KEY": x.Key}
		case *Selection:
			if _, err := x.path(); err != nil {
				return nil, err
			}
			a = map[string]any{"__DATASET": x.id, "__ENTITIES": true}
		}
		body[i] = a
	}
	out, err := db.do(ctx, request{method: "POST", path: prefix + fn + suffix, body: body})
	if err != nil {
		return nil, err
	}
	if obj, ok := out.(map[string]any); ok {
		if v, ok := obj["result"]; ok && len(obj) == 1 {
			return v, nil
		}
		class := str(obj["__DATACLASS"])
		if class == "" {
			class = str(obj["__entityModel"])
		}
		if class != "" && obj["__KEY"] != nil {
			return db.row(ctx, class, obj, nil)
		}
	}
	return out, nil
}

var _ json.Marshaler = Date{}
