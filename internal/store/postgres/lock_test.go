// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package postgres

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type queryCountTracer struct {
	queries atomic.Int64
}

func (t *queryCountTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	t.queries.Add(1)
	return ctx
}

func (t *queryCountTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// roundTripConn wraps a net.Conn and counts client-to-server wire round trips:
// each transition from reading (or initial idle) into writing starts a new trip.
type roundTripConn struct {
	net.Conn
	mu      sync.Mutex
	inWrite bool
	trips   *atomic.Int64
}

func (c *roundTripConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if !c.inWrite {
		c.inWrite = true
		c.trips.Add(1)
	}
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *roundTripConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	c.inWrite = false
	c.mu.Unlock()
	return c.Conn.Read(p)
}

// TestLockAcquireRoundTrips verifies that tryAcquire executes in a single SQL
// query and a single TCP wire round trip for both shared and exclusive modes,
// whether acquired or blocked.
func TestLockAcquireRoundTrips(t *testing.T) {
	ctx := t.Context()

	cfg, err := pgxpool.ParseConfig(testURL(t))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	// Pin to 1 connection so every call after warmup reuses the same cached
	// prepared statement on that connection.
	cfg.MaxConns = 1
	cfg.MinConns = 1

	tracer := &queryCountTracer{}
	var wireTrips atomic.Int64
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	cfg.ConnConfig.Tracer = tracer
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &roundTripConn{Conn: conn, trips: &wireTrips}, nil
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := createSchema(ctx, pool); err != nil {
		t.Fatalf("createSchema: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE locks`); err != nil {
		t.Fatalf("truncate locks: %v", err)
	}

	s := &Store{
		pool: pool,
		opts: Options{
			LockTTL:           30 * time.Second,
			LockRetryInterval: 20 * time.Millisecond,
		},
	}

	// Warm up pgx's per-connection prepared statement cache for try_acquire_lock.
	if ok, err := s.tryAcquire(ctx, "lock:task:default:warmup", "warm", lockModeExclusive); err != nil || !ok {
		t.Fatalf("warmup tryAcquire = (%v, %v), want (true, nil)", ok, err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE locks`); err != nil {
		t.Fatalf("truncate locks after warmup: %v", err)
	}

	assertOneRoundTrip := func(name, key, token string, mode lockMode, wantAcquired bool) {
		t.Helper()
		tracer.queries.Store(0)
		wireTrips.Store(0)

		got, err := s.tryAcquire(ctx, key, token, mode)
		if err != nil {
			t.Fatalf("%s: tryAcquire error: %v", name, err)
		}
		if got != wantAcquired {
			t.Fatalf("%s: tryAcquire = %v, want %v", name, got, wantAcquired)
		}
		if q := tracer.queries.Load(); q != 1 {
			t.Errorf("%s: SQL queries = %d, want 1", name, q)
		}
		if rt := wireTrips.Load(); rt != 1 {
			t.Errorf("%s: TCP wire round trips = %d, want 1", name, rt)
		}
	}

	key := "lock:workspace:default:rt"
	assertOneRoundTrip("exclusive_acquired", key, "tok-x1", lockModeExclusive, true)
	assertOneRoundTrip("exclusive_blocked_by_x", key, "tok-x2", lockModeExclusive, false)
	assertOneRoundTrip("shared_blocked_by_x", key, "tok-s1", lockModeShared, false)

	if _, err := pool.Exec(ctx, `DELETE FROM locks WHERE key = $1 AND token = $2`, key, "tok-x1"); err != nil {
		t.Fatalf("release tok-x1: %v", err)
	}

	assertOneRoundTrip("shared_acquired_first", key, "tok-s1", lockModeShared, true)
	assertOneRoundTrip("shared_acquired_second", key, "tok-s2", lockModeShared, true)
	assertOneRoundTrip("exclusive_blocked_by_s", key, "tok-x3", lockModeExclusive, false)

	// Invalid or NULL modes must be rejected by try_acquire_lock.
	for _, badMode := range []any{"INVALID", "", nil} {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT try_acquire_lock($1, 'tok-bad', $2, 1000)`, key, badMode).Scan(&ok); err == nil {
			t.Errorf("try_acquire_lock with mode %v succeeded (acquired=%v), want error", badMode, ok)
		}
	}
}

// TestLockExpiredLeaseTakeoverModes verifies expired-lease cleanup and takeover
// across shared and exclusive lock combinations.
func TestLockExpiredLeaseTakeoverModes(t *testing.T) {
	s := openTest(t, Options{LockTTL: 2 * time.Second, LockRetryInterval: 20 * time.Millisecond})
	ctx := t.Context()

	// 1. Shared lock takes over an expired exclusive lease.
	key1 := "lock:workspace:default:exp-x-to-s"
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO locks (key, token, mode, expires_at)
		VALUES ($1, 'dead-x', 'X', clock_timestamp() - interval '1 second')`, key1); err != nil {
		t.Fatal(err)
	}
	ok, err := s.tryAcquire(ctx, key1, "live-s", lockModeShared)
	if err != nil || !ok {
		t.Fatalf("shared tryAcquire over expired X = (%v, %v), want (true, nil)", ok, err)
	}
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM locks WHERE key = $1`, key1).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("locks rows for %s = %d, want 1 (expired X should be purged)", key1, count)
	}

	// 2. Exclusive lock takes over multiple expired shared leases.
	key2 := "lock:workspace:default:exp-s-to-x"
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO locks (key, token, mode, expires_at) VALUES
		($1, 'dead-s1', 'S', clock_timestamp() - interval '2 seconds'),
		($1, 'dead-s2', 'S', clock_timestamp() - interval '1 second')`, key2); err != nil {
		t.Fatal(err)
	}
	ok, err = s.tryAcquire(ctx, key2, "live-x", lockModeExclusive)
	if err != nil || !ok {
		t.Fatalf("exclusive tryAcquire over expired S rows = (%v, %v), want (true, nil)", ok, err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM locks WHERE key = $1`, key2).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("locks rows for %s = %d, want 1 (expired S rows should be purged)", key2, count)
	}

	// 3. One expired S row and one live S row: exclusive acquisition is blocked
	// by the live row, while the expired row is still purged.
	key3 := "lock:workspace:default:mixed-exp-live-s"
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO locks (key, token, mode, expires_at) VALUES
		($1, 'dead-s', 'S', clock_timestamp() - interval '1 second'),
		($1, 'live-s', 'S', clock_timestamp() + interval '10 seconds')`, key3); err != nil {
		t.Fatal(err)
	}
	ok, err = s.tryAcquire(ctx, key3, "blocked-x", lockModeExclusive)
	if err != nil || ok {
		t.Fatalf("exclusive tryAcquire with one live S = (%v, %v), want (false, nil)", ok, err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM locks WHERE key = $1`, key3).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("locks rows for %s = %d, want 1 (only live-s remaining)", key3, count)
	}
}

// TestLockConcurrency stresses exclusive mutual exclusion, shared parallelism,
// and mixed reader/writer contention against PostgreSQL.
func TestLockConcurrency(t *testing.T) {
	s := openTest(t, Options{LockTTL: 2 * time.Second, LockRetryInterval: 5 * time.Millisecond})

	t.Run("ExclusiveMutualExclusion", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		const workers = 12
		const rounds = 4

		var active atomic.Int32
		var acquired atomic.Int32
		start := make(chan struct{})
		var wg sync.WaitGroup

		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range rounds {
					unlock, err := s.Lock(ctx, "task", "default", "race-exclusive")
					if err != nil {
						t.Errorf("Lock: %v", err)
						return
					}
					if n := active.Add(1); n != 1 {
						t.Errorf("exclusive lock violated: %d concurrent holders on entry", n)
					}
					acquired.Add(1)
					time.Sleep(3 * time.Millisecond)
					if n := active.Load(); n != 1 {
						t.Errorf("exclusive lock violated: %d concurrent holders mid-hold", n)
					}
					active.Add(-1)
					unlock()
				}
			}()
		}

		close(start)
		wg.Wait()

		if got, want := acquired.Load(), int32(workers*rounds); got != want {
			t.Fatalf("total exclusive acquisitions = %d, want %d", got, want)
		}
	})

	t.Run("SharedParallelism", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		const readers = 6

		var active atomic.Int32
		var entered sync.WaitGroup
		entered.Add(readers)
		allEntered := make(chan struct{})
		go func() {
			entered.Wait()
			close(allEntered)
		}()

		var wg sync.WaitGroup
		for range readers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				unlock, err := s.RLock(ctx, "workspace", "default", "race-shared")
				if err != nil {
					t.Errorf("RLock: %v", err)
					return
				}
				defer unlock()

				active.Add(1)
				entered.Done()
				select {
				case <-allEntered:
				case <-ctx.Done():
					t.Errorf("timed out waiting for all %d readers to hold RLock concurrently (max active=%d)", readers, active.Load())
				}
			}()
		}
		wg.Wait()

		if got := active.Load(); got != readers {
			t.Fatalf("concurrent shared holders = %d, want %d", got, readers)
		}
	})

	t.Run("MixedSharedAndExclusiveStress", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		const (
			readers = 8
			writers = 5
			rounds  = 5
		)

		var (
			activeS atomic.Int32
			activeX atomic.Int32
			totalS  atomic.Int32
			totalX  atomic.Int32
			start   = make(chan struct{})
			wg      sync.WaitGroup
		)

		for range readers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range rounds {
					unlock, err := s.RLock(ctx, "workspace", "default", "race-mixed")
					if err != nil {
						t.Errorf("RLock: %v", err)
						return
					}
					activeS.Add(1)
					if x := activeX.Load(); x != 0 {
						t.Errorf("RWLock violated: reader entered while %d exclusive holder(s) active", x)
					}
					totalS.Add(1)
					time.Sleep(2 * time.Millisecond)
					if x := activeX.Load(); x != 0 {
						t.Errorf("RWLock violated: exclusive holder (%d) entered while reader active", x)
					}
					activeS.Add(-1)
					unlock()
				}
			}()
		}

		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range rounds {
					unlock, err := s.Lock(ctx, "workspace", "default", "race-mixed")
					if err != nil {
						t.Errorf("Lock: %v", err)
						return
					}
					x := activeX.Add(1)
					if x != 1 {
						t.Errorf("RWLock violated: %d exclusive holders active simultaneously", x)
					}
					if r := activeS.Load(); r != 0 {
						t.Errorf("RWLock violated: exclusive holder entered while %d reader(s) active", r)
					}
					totalX.Add(1)
					time.Sleep(2 * time.Millisecond)
					if x2, r2 := activeX.Load(), activeS.Load(); x2 != 1 || r2 != 0 {
						t.Errorf("RWLock violated mid-hold: activeX=%d activeS=%d", x2, r2)
					}
					activeX.Add(-1)
					unlock()
				}
			}()
		}

		close(start)
		wg.Wait()

		if got, want := totalS.Load(), int32(readers*rounds); got != want {
			t.Fatalf("total shared acquisitions = %d, want %d", got, want)
		}
		if got, want := totalX.Load(), int32(writers*rounds); got != want {
			t.Fatalf("total exclusive acquisitions = %d, want %d", got, want)
		}
	})
}
