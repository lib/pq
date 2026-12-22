package hstore

import "github.com/lib/pq"

// Hstore is a wrapper for transferring Hstore values back and forth easily.
//
// Deprecated: use pq.Hstore
//
//go:fix inline
type Hstore = pq.Hstore
