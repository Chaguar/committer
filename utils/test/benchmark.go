/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package test

import "testing"

// ReportTxPerSecond reports a tx/s custom metric on the benchmark for txCount transactions processed.
// Benchmarks that batch work (e.g., into blocks) should still size b.N in transactions and pass it, so
// that both ns/op and tx/s are reported per transaction. A benchmark that times another count hides
// ns/op, which divides by b.N.
func ReportTxPerSecond(b *testing.B, txCount int) {
	b.Helper()
	b.ReportMetric(float64(txCount)/b.Elapsed().Seconds(), "tx/s")
	if txCount != b.N {
		b.ReportMetric(0, "ns/op")
	}
}
