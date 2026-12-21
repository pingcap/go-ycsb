// Copyright 2018 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package measurement

import (
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/pingcap/go-ycsb/pkg/util"
)

type histogram struct {
	startTime time.Time
	hist      *hdrhistogram.Histogram
}

// Metric name.
const (
	ELAPSED   = "ELAPSED"
	COUNT     = "COUNT"
	QPS       = "QPS"
	AVG       = "AVG"
	MIN       = "MIN"
	MAX       = "MAX"
	PER50TH   = "PER50TH"
	PER90TH   = "PER90TH"
	PER95TH   = "PER95TH"
	PER99TH   = "PER99TH"
	PER999TH  = "PER999TH"
	PER9999TH = "PER9999TH"
)

func newHistogram() *histogram {
	h := new(histogram)
	h.startTime = time.Now()
	h.hist = hdrhistogram.New(1, 24*60*60*1000*1000, 3)
	return h
}

func (h *histogram) Measure(latency time.Duration) {
	h.hist.RecordValue(latency.Microseconds())
}

func (h *histogram) Summary(percentiles []float64) []string {
	elapsed := time.Since(h.startTime).Seconds()
	count := h.hist.TotalCount()
	row := []string{
		util.FloatToOneString(elapsed),
		util.IntToString(count),
		util.FloatToOneString(float64(count) / elapsed),
		util.IntToString(int64(h.hist.Mean())),
		util.IntToString(h.hist.Min()),
		util.IntToString(h.hist.Max()),
	}
	for _, percentile := range percentiles {
		row = append(row, util.IntToString(h.hist.ValueAtPercentile(percentile)))
	}
	return row
}
