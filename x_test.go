package pq

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq/internal/pqtest"
)

// TestContextCancelQueryWhileScan checks for race conditions that arise when
// a query context is canceled while a user is calling rows.Scan(). The code
// is based on database/sql TestIssue18429.
// See https://github.com/golang/go/issues/23519
func TestContextCancelQueryWhileScan(t *testing.T) {
	db := pqtest.MustDB(t)

	var (
		contextRaceIterations = 100
		milliWait             = 30
		sem                   = make(chan bool, 20)
		wg                    sync.WaitGroup
		// This query seems to work well for triggering race conditions between
		// the rows.Scan() call below, and the implicit rows.Close() call triggered
		// by ctx timing out.
		sql = `SELECT (g/10)::int, json_agg(g) FROM generate_series(1, 1000) g, pg_sleep($1) GROUP BY 1;`
	)

	for i := 0; i < contextRaceIterations; i++ {
		sem <- true
		wg.Add(1)
		go func() {
			defer func() {
				<-sem
				wg.Done()
			}()
			qwait := float64(time.Duration(rand.Intn(milliWait))*time.Millisecond) / 1000

			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.Intn(milliWait))*time.Millisecond)
			defer cancel()
			rows, _ := db.QueryContext(ctx, sql, qwait)
			if rows != nil {
				var d int
				var n string
				for rows.Next() {
					rows.Scan(&d, &n)
				}
				rows.Close()
			}
		}()
	}
	wg.Wait()
}
