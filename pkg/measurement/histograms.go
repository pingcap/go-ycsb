package measurement

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
)

type histograms struct {
	p *properties.Properties

	histograms  map[string]*histogram
	header      []string
	percentiles []float64
}

func (h *histograms) GenerateExtendedOutputs() {
	exportHistograms := h.p.GetBool(prop.MeasurementHistogramPercentileExport, prop.MeasurementHistogramPercentileExportDefault)
	if exportHistograms {
		exportHistogramsFilepath := h.p.GetString(prop.MeasurementHistogramPercentileExportFilepath, prop.MeasurementHistogramPercentileExportFilepathDefault)
		for op, opM := range h.histograms {
			outFile := fmt.Sprintf("%s%s-percentiles.txt", exportHistogramsFilepath, op)
			fmt.Printf("Exporting the full latency spectrum for operation '%s' in percentile output format into file: %s.\n", op, outFile)
			f, err := os.Create(outFile)
			if err != nil {
				panic("failed to create percentile output file: " + err.Error())
			}
			defer f.Close()
			w := bufio.NewWriter(f)
			_, err = opM.hist.PercentilesPrint(w, 1, 1.0)
			w.Flush()
			if err != nil {
				panic("failed to print percentiles: " + err.Error())
			}
		}
	}
}

func (h *histograms) Measure(op string, start time.Time, lan time.Duration) {
	opM, ok := h.histograms[op]
	if !ok {
		opM = newHistogram()
		h.histograms[op] = opM
	}

	opM.Measure(lan)
}

func (h *histograms) summary() map[string][]string {
	summaries := make(map[string][]string, len(h.histograms))
	for op, opM := range h.histograms {
		summaries[op] = opM.Summary(h.percentiles)
	}
	return summaries
}

func (h *histograms) Summary() {
	h.Output(os.Stdout)
}

func (h *histograms) Output(w io.Writer) error {
	summaries := h.summary()
	keys := make([]string, 0, len(summaries))
	for k := range summaries {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	lines := [][]string{}
	for _, op := range keys {
		line := []string{op}
		line = append(line, summaries[op]...)
		lines = append(lines, line)
	}

	outputStyle := h.p.GetString(prop.OutputStyle, util.OutputStylePlain)
	switch outputStyle {
	case util.OutputStylePlain:
		util.RenderString(w, "%-6s - %s\n", h.header, lines)
	case util.OutputStyleJson:
		util.RenderJson(w, h.header, lines)
	case util.OutputStyleTable:
		util.RenderTable(w, h.header, lines)
	default:
		panic("unsupported outputstyle: " + outputStyle)
	}
	return nil
}

func InitHistograms(p *properties.Properties) *histograms {
	percentiles := histogramPercentiles(p)
	header := []string{"Operation", "Takes(s)", "Count", "OPS", "Avg(us)", "Min(us)", "Max(us)"}
	for _, percentile := range percentiles {
		header = append(header, strconv.FormatFloat(percentile, 'f', -1, 64)+"th(us)")
	}
	return &histograms{
		header:      header,
		percentiles: percentiles,
		p:           p,
		histograms:  make(map[string]*histogram, 16),
	}
}

func histogramPercentiles(p *properties.Properties) []float64 {
	defaults := []float64{50, 90, 95, 99, 99.9, 99.99}
	raw, ok := p.Get(prop.MeasurementHistogramPercentiles)
	if !ok {
		return defaults
	}
	var percentiles []float64
	seen := make(map[float64]bool)
	for _, item := range strings.Split(raw, ",") {
		value, err := strconv.ParseFloat(strings.TrimSpace(item), 64)
		if err != nil || math.IsNaN(value) || value < 0 || value > 100 {
			log.Printf("invalid %s, using default percentiles", prop.MeasurementHistogramPercentiles)
			return defaults
		}
		if !seen[value] {
			percentiles = append(percentiles, value)
			seen[value] = true
		}
	}
	return percentiles
}
