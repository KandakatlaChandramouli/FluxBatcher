package telemetry

import (
	"encoding/csv"
	"os"
	"strconv"
	"time"
)

type BenchmarkResult struct {
	Timestamp  string
	Workload   string
	Workers    int
	Requests   int
	Completed  uint64
	Dropped    uint64
	ElapsedMs  int64
	P50Us      uint64
	P95Us      uint64
	P99Us      uint64
	Throughput float64
}

func AppendBenchmarkCSV(
	path string,
	r BenchmarkResult,
) error {

	fileExists := true

	if _, err := os.Stat(path); os.IsNotExist(err) {
		fileExists = false
	}

	f, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_WRONLY|os.O_APPEND,
		0644,
	)
	if err != nil {
		return err
	}

	defer f.Close()

	w := csv.NewWriter(f)

	if !fileExists {

		header := []string{
			"timestamp",
			"workload",
			"workers",
			"requests",
			"completed",
			"dropped",
			"elapsed_ms",
			"p50_us",
			"p95_us",
			"p99_us",
			"throughput_rps",
		}

		if err := w.Write(header); err != nil {
			return err
		}
	}

	row := []string{
		r.Timestamp,
		r.Workload,
		strconv.Itoa(r.Workers),
		strconv.Itoa(r.Requests),
		strconv.FormatUint(r.Completed, 10),
		strconv.FormatUint(r.Dropped, 10),
		strconv.FormatInt(r.ElapsedMs, 10),
		strconv.FormatUint(r.P50Us, 10),
		strconv.FormatUint(r.P95Us, 10),
		strconv.FormatUint(r.P99Us, 10),
		strconv.FormatFloat(r.Throughput, 'f', 2, 64),
	}

	if err := w.Write(row); err != nil {
		return err
	}

	w.Flush()

	return w.Error()
}

func NewBenchmarkResult(
	workload string,
	workers int,
	requests int,
	completed uint64,
	dropped uint64,
	elapsed time.Duration,
	p50 uint64,
	p95 uint64,
	p99 uint64,
) BenchmarkResult {

	throughput := 0.0

	if elapsed > 0 {
		throughput = float64(completed) / elapsed.Seconds()
	}

	return BenchmarkResult{
		Timestamp:  time.Now().Format(time.RFC3339),
		Workload:   workload,
		Workers:    workers,
		Requests:   requests,
		Completed:  completed,
		Dropped:    dropped,
		ElapsedMs:  elapsed.Milliseconds(),
		P50Us:      p50,
		P95Us:      p95,
		P99Us:      p99,
		Throughput: throughput,
	}
}
