package orda

import (
	"context"
	"encoding/json"
	"strings"
)

// Dataclass describes one exposed table.
type Dataclass struct {
	Name       string
	Key        []string
	Attributes map[string]Attribute
}

// Attribute describes one exposed field, relation or computed attribute.
type Attribute struct{ Name, Kind, Type string }

// target is the dataclass that a relation leads to.
func (a Attribute) target() string { return strings.TrimSuffix(a.Type, "Selection") }

// Ref is an N->1 relation that was not fetched: only the related key is known.
// Use it in Insert or Update to set a relation.
type Ref struct{ Dataclass, Key string }

// Deferred is an image, BLOB or 1->N relation left on the server. Read files with DB.Download.
type Deferred struct{ URI string }

// Row is one entity. Values hold nil, bool, int64, float64, string, Date, Ref, Deferred, *Row, []*Row,
// or decoded JSON in which numbers are json.Number.
type Row struct {
	Dataclass, Key string
	Stamp          int64
	Columns        []string // in the order asked for; unordered if no columns were named
	Values         map[string]any
}

func (r *Row) Text(column string) string { s, _ := r.Values[column].(string); return s }
func (r *Row) Int(column string) int64   { n, _ := r.Values[column].(int64); return n }
func (r *Row) Bool(column string) bool   { b, _ := r.Values[column].(bool); return b }
func (r *Row) Date(column string) Date   { d, _ := r.Values[column].(Date); return d }
func (r *Row) IsNull(column string) bool { return r.Values[column] == nil }
func (r *Row) Float(column string) float64 {
	if n, ok := r.Values[column].(int64); ok {
		return float64(n)
	}
	f, _ := r.Values[column].(float64)
	return f
}

// Catalog returns the exposed dataclasses. It is read once.
func (db *DB) Catalog(ctx context.Context) (map[string]*Dataclass, error) {
	db.mu.Lock()
	known := db.catalog
	db.mu.Unlock()
	if known != nil {
		return known, nil
	}
	out, err := db.do(ctx, request{method: "GET", path: "$catalog/$all"})
	if err != nil {
		return nil, err
	}
	raw, _ := out.(map[string]any)
	props, _ := raw["properties"].(map[string]any)
	bracket, _ := props["supportJSONEntityKey"].(bool)
	catalog := map[string]*Dataclass{}
	for _, d := range objects(raw["dataClasses"]) {
		dc := &Dataclass{Name: str(d["name"]), Attributes: map[string]Attribute{}}
		for _, a := range objects(d["attributes"]) {
			n := str(a["name"])
			dc.Attributes[n] = Attribute{n, str(a["kind"]), str(a["type"])}
		}
		for _, k := range objects(d["key"]) {
			dc.Key = append(dc.Key, str(k["name"]))
		}
		catalog[dc.Name] = dc
	}
	db.mu.Lock()
	db.catalog, db.bracket = catalog, bracket
	db.mu.Unlock()
	return catalog, nil
}

func objects(v any) []map[string]any {
	list, _ := v.([]any)
	var out []map[string]any
	for _, x := range list {
		if m, ok := x.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func (db *DB) entity(ctx context.Context, dataclass, key string) (string, error) {
	if _, err := db.Catalog(ctx); err != nil {
		return "", err
	}
	if _, err := name(dataclass, "dataclass", nameRe); err != nil {
		return "", err
	}
	db.mu.Lock()
	bracket := db.bracket
	db.mu.Unlock()
	return entityPath(pct(dataclass), key, bracket), nil
}

// attribute follows relations along a dotted path.
func attribute(catalog map[string]*Dataclass, dataclass, path string) (a Attribute) {
	for _, part := range strings.Split(path, ".") {
		dc := catalog[dataclass]
		if dc == nil {
			return Attribute{}
		}
		a = dc.Attributes[part]
		dataclass = a.target()
	}
	return a
}

func (db *DB) row(ctx context.Context, dataclass string, body any, columns []string) (*Row, error) {
	catalog, err := db.Catalog(ctx)
	if err != nil {
		return nil, err
	}
	raw, _ := body.(map[string]any)
	return decodeRow(catalog, dataclass, raw, columns), nil
}

func keyText(v any) string {
	if n, ok := v.(json.Number); ok {
		return n.String()
	}
	return str(v)
}

func decodeRow(catalog map[string]*Dataclass, dataclass string, raw map[string]any, columns []string) *Row {
	r := &Row{Dataclass: dataclass, Key: keyText(raw["__KEY"]), Stamp: integer(raw["__STAMP"]), Values: map[string]any{}}
	all := len(columns) == 0
	for _, c := range columns {
		if strings.HasSuffix(c, "*") {
			all = true
		} else {
			r.Columns = append(r.Columns, c)
		}
	}
	if all {
		seen := map[string]bool{}
		for _, c := range r.Columns {
			seen[c] = true
		}
		for n := range raw {
			if !strings.HasPrefix(n, "__") && n != "uri" && !seen[n] {
				r.Columns = append(r.Columns, n)
			}
		}
	}
	for _, c := range r.Columns {
		var v any = raw
		for _, part := range strings.Split(c, ".") {
			v = step(v, part)
		}
		r.Values[c] = decodeValue(catalog, attribute(catalog, dataclass, c), v)
	}
	return r
}

// step goes into an object, or into every entity of a 1->N relation.
func step(v any, part string) any {
	obj, ok := v.(map[string]any)
	if ok {
		if list, ok := obj["__ENTITIES"].([]any); ok {
			v = list
		} else {
			return obj[part]
		}
	}
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := []any{}
	for _, x := range objects(list) {
		if inner, ok := x["__ENTITIES"]; ok {
			for _, e := range objects(inner) {
				out = append(out, e[part])
			}
		} else {
			out = append(out, x[part])
		}
	}
	return out
}

func decodeValue(catalog map[string]*Dataclass, a Attribute, v any) any {
	switch x := v.(type) {
	case map[string]any:
		if d, ok := x["__deferred"].(map[string]any); ok {
			if key, ok := d["__KEY"]; ok {
				return Ref{a.Type, keyText(key)}
			}
			return Deferred{str(d["uri"])}
		}
		if list, ok := x["__ENTITIES"]; ok {
			rows := []*Row{}
			for _, e := range objects(list) {
				rows = append(rows, decodeRow(catalog, a.target(), e, nil))
			}
			return rows
		}
		if a.Kind == "relatedEntity" {
			return decodeRow(catalog, a.Type, x, nil)
		}
	case []any:
		if a.Type != "object" && a.Kind != "" { // one value per related entity
			out := make([]any, len(x))
			for i := range x {
				out[i] = decodeValue(catalog, a, x[i])
			}
			return out
		}
	case string:
		if a.Type == "date" {
			if d, ok := decodeDate(x); ok {
				return d
			}
			return nil
		}
	case json.Number:
		if n, err := x.Int64(); err == nil && a.Type != "number" {
			return n
		}
		if a.Type == "number" {
			f, _ := x.Float64()
			return f
		}
		return x // does not fit: keep every digit
	}
	return v
}

func (db *DB) encode(ctx context.Context, dataclass string, values map[string]any) (map[string]any, error) {
	catalog, err := db.Catalog(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	for n, v := range values {
		if attribute(catalog, dataclass, n).Kind == "" || strings.Contains(n, ".") {
			return nil, usage("%s has no attribute %q", dataclass, n)
		}
		switch x := v.(type) {
		case Ref:
			v = map[string]any{"__KEY": x.Key}
		case *Row:
			v = map[string]any{"__KEY": x.Key}
		case Date:
			v = x.wire()
		case Deferred:
			return nil, usage("%s was not fetched; leave it out of the write", n)
		}
		out[n] = v
	}
	return out, nil
}
