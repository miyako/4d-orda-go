# ORDA for Go

Query and update a 4D datastore from Go, over REST. PDO-style API, 4D query syntax, no SQL.
**Unofficial; not affiliated with 4D.** Prototype: not yet verified against a real 4D server.

Go 1.24 or later. Standard library only. Replace `yourname` in `go.mod` before publishing.

```go
db, err := orda.Open(ctx, "https://host", orda.Options{
    Credentials: map[string]any{"name": "Henry", "password": "..."},
    Session:     &orda.FileSession{Path: "4d-session"},
})
rows, err := db.Query(ctx, "Employee", orda.Query{
    Where: "salary > :min AND employer.name === :co", Params: orda.P{"min": 20000, "co": "Acme"},
    Columns: []string{"ID", "lastName", "employer.name"}, Order: "lastName",
})
for row, err := range rows.All() { ... row.Text("lastName") }

row, err := db.Get(ctx, "Employee", "42")
row, err = db.Update(ctx, row, map[string]any{"salary": 52000})
if errors.Is(err, orda.ErrStale) { ... }           // someone saved it first

rich, err := db.Select(ctx, "Employee", orda.Query{Where: "salary > 20000"})   // kept on the server
defer rich.Release(ctx)
both, err := rich.Intersection(ctx, paris)         // also Union, Difference, Filter, OrderBy, Intersects
```

- A `DB` is safe for several goroutines. A `Rows` is not.
- The default HTTP client stops after 30 seconds, downloads included. Pass `HTTPClient` for large files.
- On Windows there is no lock between processes: several may each log in when a session expires.
- In 4D: enable *Expose as REST server*, use force login, and write an exposed `authentify()` that calls
  `Session.setPrivileges()`. Without force login, every exposed table is open to anyone.
- `=` treats `@` as a wildcard, even in bound values. Use `===` for exact matches.
- 4D has no standard "wrong password" reply. Check the login result, or expect an authentication error from the first
  read.
- In services, pass a saved session, so that workers share one 4D session and licence. Each server and login gets its
  own file beside the path you give. Keep that folder private: the files are logins. With a saved session, login
  happens at the first request that needs it, not when connecting.
- The protocol rules, limits and open questions are in [`4d-orda-spec`](https://github.com/miyako/4d-orda-spec).

## Tests

    go test -race ./...        # also needs python3, for the mock server

`testdata/spec/` is a copy of `conformance/` from [`4d-orda-spec`](https://github.com/miyako/4d-orda-spec).
