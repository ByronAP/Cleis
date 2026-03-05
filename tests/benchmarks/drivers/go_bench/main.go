// Cleis Go benchmark driver — reads JSON config from stdin, runs benchmarks, writes JSON to stdout.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	cleis "github.com/cleis-db/cleis-go"
)

const (
	perOpTimeout         = 10 * time.Second // 10s per operation max
	maxConsecutiveErrors = 50               // abort after 50 consecutive errors
)

type Config struct {
	Host       string   `json:"host"`
	Port       int      `json:"port"`
	Transport  string   `json:"transport"`
	Operations int      `json:"operations"`
	ValueSize  int      `json:"value_size"`
	Benchmarks []string `json:"benchmarks"`
}

type BenchResult struct {
	OpsPerSec int     `json:"ops_per_sec"`
	AvgUs     float64 `json:"avg_us"`
	P50Us     float64 `json:"p50_us"`
	P99Us     float64 `json:"p99_us"`
	P999Us    float64 `json:"p999_us"`
	MinUs     float64 `json:"min_us"`
	MaxUs     float64 `json:"max_us"`
	TotalOps  int     `json:"total_ops"`
	Errors    int     `json:"errors"`
}

type Output struct {
	Benchmarks map[string]BenchResult `json:"benchmarks"`
}

func percentile(sorted []float64, p float64) float64 {
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func computeResult(latencies []float64, errors int) BenchResult {
	if len(latencies) == 0 {
		return BenchResult{Errors: errors}
	}
	sort.Float64s(latencies)
	sum := 0.0
	for _, l := range latencies {
		sum += l
	}
	totalS := sum / 1_000_000.0
	avg := sum / float64(len(latencies))

	return BenchResult{
		OpsPerSec: int(float64(len(latencies)) / totalS),
		AvgUs:     float64(int(avg*10)) / 10.0,
		P50Us:     float64(int(percentile(latencies, 0.50)*10)) / 10.0,
		P99Us:     float64(int(percentile(latencies, 0.99)*10)) / 10.0,
		P999Us:    float64(int(percentile(latencies, 0.999)*10)) / 10.0,
		MinUs:     float64(int(latencies[0]*10)) / 10.0,
		MaxUs:     float64(int(latencies[len(latencies)-1]*10)) / 10.0,
		TotalOps:  len(latencies),
		Errors:    errors,
	}
}

func main() {
	var config Config
	if err := json.NewDecoder(os.Stdin).Decode(&config); err != nil {
		log.Fatal(err)
	}

	bgCtx := context.Background()
	addr := fmt.Sprintf("%s:%d", config.Host, config.Port)
	value := make([]byte, config.ValueSize)
	rand.Read(value)

	// Connect with TLS (default opts have UseTLS: true)
	client, err := cleis.Dial(addr)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// Verify connection with a ping first
	_, err = client.Ping(bgCtx)
	if err != nil {
		log.Fatalf("ping: %v", err)
	}
	fmt.Fprintln(os.Stderr, "[bench] Connected to", addr)

	results := make(map[string]BenchResult)

	for _, bench := range config.Benchmarks {
		latencies := make([]float64, 0, config.Operations)
		errors := 0
		consecutiveErrors := 0

		switch bench {
		case "set":
			for i := 0; i < config.Operations; i++ {
				if consecutiveErrors >= maxConsecutiveErrors {
					break
				}
				key := fmt.Sprintf("bench:go:set:%d", i)
				ctx, cancel := context.WithTimeout(bgCtx, perOpTimeout)
				t0 := time.Now()
				err := client.Set(ctx, key, value, 0)
				cancel()
				if err != nil {
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] SET error #%d: %v\n", errors, err)
					}
				} else {
					latencies = append(latencies, float64(time.Since(t0).Microseconds()))
					consecutiveErrors = 0
				}
			}
		case "get":
			preload := config.Operations
			if preload > 10000 {
				preload = 10000
			}
			for i := 0; i < preload; i++ {
				_ = client.Set(bgCtx, fmt.Sprintf("bench:go:get:%d", i), value, 0)
			}
			for i := 0; i < config.Operations; i++ {
				if consecutiveErrors >= maxConsecutiveErrors {
					break
				}
				key := fmt.Sprintf("bench:go:get:%d", i%preload)
				ctx, cancel := context.WithTimeout(bgCtx, perOpTimeout)
				t0 := time.Now()
				_, err := client.Get(ctx, key)
				cancel()
				if err != nil {
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] GET error #%d: %v\n", errors, err)
					}
				} else {
					latencies = append(latencies, float64(time.Since(t0).Microseconds()))
					consecutiveErrors = 0
				}
			}
		case "mixed":
			preload := config.Operations
			if preload > 10000 {
				preload = 10000
			}
			for i := 0; i < preload; i++ {
				_ = client.Set(bgCtx, fmt.Sprintf("bench:go:mix:%d", i), value, 0)
			}
			for i := 0; i < config.Operations; i++ {
				if consecutiveErrors >= maxConsecutiveErrors {
					break
				}
				key := fmt.Sprintf("bench:go:mix:%d", i%preload)
				ctx, cancel := context.WithTimeout(bgCtx, perOpTimeout)
				t0 := time.Now()
				var opErr error
				if i%2 == 0 {
					opErr = client.Set(ctx, key, value, 0)
				} else {
					_, opErr = client.Get(ctx, key)
				}
				cancel()
				if opErr != nil {
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] MIXED error #%d: %v\n", errors, opErr)
					}
				} else {
					latencies = append(latencies, float64(time.Since(t0).Microseconds()))
					consecutiveErrors = 0
				}
			}
		case "txn_commit":
			for i := 0; i < config.Operations; i++ {
				if consecutiveErrors >= maxConsecutiveErrors {
					break
				}
				ctx, cancel := context.WithTimeout(bgCtx, perOpTimeout)
				t0 := time.Now()
				tx, err := client.Begin(ctx)
				if err != nil {
					cancel()
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] TXN_BEGIN error: %v\n", err)
					}
					continue
				}
				if err := tx.Set(ctx, fmt.Sprintf("bench:go:txn:%d", i), value); err != nil {
					cancel()
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] TXN_SET error: %v\n", err)
					}
					continue
				}
				if _, err := tx.Commit(ctx); err != nil {
					cancel()
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] TXN_COMMIT error: %v\n", err)
					}
					continue
				}
				cancel()
				latencies = append(latencies, float64(time.Since(t0).Microseconds()))
				consecutiveErrors = 0
			}
		case "txn_exec":
			for i := 0; i < config.Operations; i++ {
				if consecutiveErrors >= maxConsecutiveErrors {
					break
				}
				ctx, cancel := context.WithTimeout(bgCtx, perOpTimeout)
				t0 := time.Now()
				op := cleis.TxnExecOp{
					Op:    "set",
					Key:   fmt.Sprintf("bench:go:exec:%d", i),
					Value: value,
				}
				resp, err := client.Exec(ctx, []cleis.TxnExecOp{op}, nil)
				cancel()
				if err != nil {
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] TXN_EXEC error: %v\n", err)
					}
				} else if !resp.Ok {
					errors++
					consecutiveErrors++
					if errors <= 3 {
						fmt.Fprintf(os.Stderr, "[bench] TXN_EXEC response not ok\n")
					}
				} else {
					latencies = append(latencies, float64(time.Since(t0).Microseconds()))
					consecutiveErrors = 0
				}
			}
		}

		if consecutiveErrors >= maxConsecutiveErrors {
			fmt.Fprintf(os.Stderr, "[bench] %s ABORTED after %d consecutive errors\n", bench, maxConsecutiveErrors)
		}
		fmt.Fprintf(os.Stderr, "[bench] %s done: %d ok, %d errors\n", bench, len(latencies), errors)
		results[bench] = computeResult(latencies, errors)
	}

	output := Output{Benchmarks: results}
	json.NewEncoder(os.Stdout).Encode(output)
}
