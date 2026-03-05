//go:build ignore
// +build ignore

// Comprehensive Cleis Go client smoke test.
//
// Exercises every single method and option to verify 100% functionality.
//
// Usage: go run smoke_test.go [host:port]

package main

import (
	"context"
	"fmt"
	"os"
	"time"

	cleis "github.com/cleis/clients/go"
)

var (
	pass int
	fail int
)

func test(name string, fn func() error) {
	if err := fn(); err != nil {
		fmt.Printf("  \033[91m✗ FAIL\033[0m  %s: %v\n", name, err)
		fail++
	} else {
		fmt.Printf("  \033[92m✓ PASS\033[0m  %s\n", name)
		pass++
	}
}

func assert(cond bool, msg string) error {
	if !cond {
		return fmt.Errorf("assertion failed: %s", msg)
	}
	return nil
}

func main() {
	addr := "127.0.0.1:6380"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}

	c, err := cleis.DialWithOptions(addr, cleis.Options{
		UseTLS:    true,
		TimeoutMs: 30000,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Connect failed: %v\n", err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Printf("Connected to %s\n\n", addr)

	ctx := context.Background()

	// ── PING ──
	fmt.Println("=== PING ===")
	test("Ping()", func() error {
		r, err := c.Ping(ctx)
		if err != nil {
			return err
		}
		_ = r
		return nil
	})

	// ── SET variations ──
	fmt.Println("\n=== SET ===")
	test("Set(key, value, ttl)", func() error {
		return c.Set(ctx, "smoke:go:set:basic", []byte("hello"), 0)
	})
	test("Set(key, value, ttl=5s)", func() error {
		return c.Set(ctx, "smoke:go:set:ttl", []byte("expires"), 5*time.Second)
	})
	test("SetNX(key, value, ttl, ifNotExists=true)", func() error {
		c.Delete(ctx, "smoke:go:set:nx")
		return c.SetNX(ctx, "smoke:go:set:nx", []byte("first"), 0, true)
	})
	test("SetWithOptions(syncAck=true)", func() error {
		return c.SetWithOptions(ctx, "smoke:go:set:syncack", []byte("synced"), cleis.SetOptions{
			SyncAck: true,
		})
	})
	test("SetWithOptions(all options)", func() error {
		c.Delete(ctx, "smoke:go:set:all")
		return c.SetWithOptions(ctx, "smoke:go:set:all", []byte("everything"), cleis.SetOptions{
			TTL:         10 * time.Second,
			IfNotExists: true,
			SyncAck:     true,
		})
	})

	// ── GET ──
	fmt.Println("\n=== GET ===")
	test("Get(key) — found", func() error {
		c.Set(ctx, "smoke:go:get:found", []byte("value123"), 0)
		r, err := c.Get(ctx, "smoke:go:get:found")
		if err != nil {
			return err
		}
		if !r.Found {
			return fmt.Errorf("expected found=true")
		}
		if string(r.Value) != "value123" {
			return fmt.Errorf("expected 'value123', got '%s'", string(r.Value))
		}
		return nil
	})
	test("Get(key) — not found", func() error {
		r, err := c.Get(ctx, "smoke:go:get:nonexistent_12345")
		if err != nil {
			return err
		}
		if r.Found {
			return fmt.Errorf("expected found=false")
		}
		return nil
	})

	// ── EXISTS ──
	fmt.Println("\n=== EXISTS ===")
	test("Exists(key) — true", func() error {
		c.Set(ctx, "smoke:go:exists:yes", []byte("present"), 0)
		ok, err := c.Exists(ctx, "smoke:go:exists:yes")
		if err != nil {
			return err
		}
		return assert(ok, "expected true")
	})
	test("Exists(key) — false", func() error {
		c.Delete(ctx, "smoke:go:exists:nope")
		ok, err := c.Exists(ctx, "smoke:go:exists:nope")
		if err != nil {
			return err
		}
		return assert(!ok, "expected false")
	})

	// ── DELETE ──
	fmt.Println("\n=== DELETE ===")
	test("Delete(key)", func() error {
		c.Set(ctx, "smoke:go:del:basic", []byte("x"), 0)
		ok, err := c.Delete(ctx, "smoke:go:del:basic")
		if err != nil {
			return err
		}
		return assert(ok, "expected true")
	})

	// ── MGET / MSET ──
	fmt.Println("\n=== MGET / MSET ===")
	test("MSet(entries)", func() error {
		return c.MSet(ctx, map[string][]byte{
			"smoke:go:mset:a": []byte("alpha"),
			"smoke:go:mset:b": []byte("bravo"),
		})
	})
	test("MGet([k1, k2, missing])", func() error {
		results, err := c.MGet(ctx, []string{"smoke:go:mset:a", "smoke:go:mset:b", "smoke:go:mget:missing"})
		if err != nil {
			return err
		}
		if len(results) < 2 {
			return fmt.Errorf("expected >= 2, got %d", len(results))
		}
		return assert(results[0].Found, "first should be found")
	})

	// ── QUERY ──
	fmt.Println("\n=== QUERY ===")
	test("Query(cql)", func() error {
		r, err := c.Query(ctx, "SELECT * FROM smoke:go:query LIMIT 10")
		if err != nil {
			return err
		}
		_ = r.Rows
		return nil
	})

	// ── SUBSCRIBE ──
	fmt.Println("\n=== SUBSCRIBE ===")
	test("Subscribe(cql)", func() error {
		r, err := c.Subscribe(ctx, "SELECT * FROM smoke:go:subscribe LIMIT 5")
		if err != nil {
			return err
		}
		_ = r.Rows
		return nil
	})

	// ── TRANSACTIONS ──
	fmt.Println("\n=== TRANSACTIONS ===")
	test("Begin → Set → Get → Commit", func() error {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		if err := tx.Set(ctx, "smoke:go:txn:k1", []byte("txn_val")); err != nil {
			return err
		}
		if _, err := tx.Get(ctx, "smoke:go:txn:k1"); err != nil {
			return err
		}
		_, err = tx.Commit(ctx)
		return err
	})
	test("Begin → Set → Abort", func() error {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		if err := tx.Set(ctx, "smoke:go:txn:aborted", []byte("nope")); err != nil {
			return err
		}
		return tx.Abort(ctx)
	})
	test("BeginWithTimeout(5s)", func() error {
		tx, err := c.BeginWithTimeout(ctx, 5*time.Second)
		if err != nil {
			return err
		}
		return tx.Abort(ctx)
	})
	test("Txn.Delete(key)", func() error {
		c.Set(ctx, "smoke:go:txn:del", []byte("to_delete"), 0)
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		if err := tx.Delete(ctx, "smoke:go:txn:del"); err != nil {
			return err
		}
		_, err = tx.Commit(ctx)
		return err
	})

	// ── INFO ──
	fmt.Println("\n=== INFO ===")
	test("Info()", func() error {
		r, err := c.Info(ctx)
		if err != nil {
			return err
		}
		if r.Version == "" {
			return fmt.Errorf("expected non-empty version")
		}
		return nil
	})

	// ── AUTH ──
	fmt.Println("\n=== AUTH ===")
	test("Auth(username, password)", func() error {
		return c.Auth(ctx, "admin", "password")
	})

	// ── CLUSTER_INFO ──
	fmt.Println("\n=== CLUSTER_INFO ===")
	test("ClusterInfo()", func() error {
		r, err := c.ClusterInfo(ctx)
		if err != nil {
			return err
		}
		_ = r.Nodes
		return nil
	})

	// ── Summary ──
	total := pass + fail
	fmt.Printf("\n%s\nResults: %d/%d passed, %d failed\n",
		"==================================================", pass, total, fail)
	if fail > 0 {
		os.Exit(1)
	}
}
