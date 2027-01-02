## Read/Write Routing

If `ReadOnlyConnString` is set in config, reads are routed to the read pool automatically for builder-based reads.

- Force read pool: `db.QueryRead()` or `db.Query().UseReadPool()`
- Force primary: `db.Query().UsePrimary()`

Writes (Exec/Insert/Update/Delete) go to primary, also with `RETURNING` and as `Raw` SQL: only a statement that purely reads goes to the read pool. `SELECT ... FOR UPDATE` and a `WITH` that writes use the primary. A function that writes cannot be recognized; call it with `UsePrimary()`.

Queries of a transaction always stay in it.
