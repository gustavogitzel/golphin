package storage

// Datasources aggregates the datasource lifecycles the application owns, so the
// bootstrap can release them uniformly regardless of backend (PostgreSQL pool,
// Scylla sessions, ...). S3/DynamoDB clients are stateless HTTP clients and do
// not register a closer.
type Datasources struct {
	closers []func()
}

// Add registers a datasource closer (e.g. a pool.Close or session.Close). Nil
// closers are ignored.
func (d *Datasources) Add(closer func()) {
	if closer == nil {
		return
	}
	d.closers = append(d.closers, closer)
}

// Close releases every registered datasource, last registered first.
func (d *Datasources) Close() {
	for i := len(d.closers) - 1; i >= 0; i-- {
		d.closers[i]()
	}
}
