package measurement

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
)

func TestHistogramPercentileOutput(t *testing.T) {
	for _, style := range []string{util.OutputStylePlain, util.OutputStyleJson, util.OutputStyleTable} {
		t.Run(style, func(t *testing.T) {
			p := properties.NewProperties()
			p.Set(prop.OutputStyle, style)
			p.Set(prop.MeasurementHistogramPercentiles, "100, 25.5, 25.50")
			h := InitHistograms(p)
			for i := 1; i <= 100; i++ {
				h.Measure("READ", time.Now(), time.Duration(i)*time.Microsecond)
			}
			var buf bytes.Buffer
			if err := h.Output(&buf); err != nil {
				t.Fatal(err)
			}
			if got := h.summary()["READ"][6:]; !reflect.DeepEqual(got, []string{"100", "26"}) {
				t.Fatalf("unexpected percentile values %v", got)
			}
			text := strings.ToLower(buf.String())
			if !strings.Contains(text, "100th(us)") || !strings.Contains(text, "25.5th(us)") || strings.Contains(text, "99th(us)") {
				t.Fatal(text)
			}
			if style == util.OutputStyleJson {
				var rows []map[string]string
				if err := json.Unmarshal(buf.Bytes(), &rows); err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0]["100th(us)"] != "100" || rows[0]["25.5th(us)"] != "26" {
					t.Fatal(rows)
				}
			}
		})
	}
}

func TestHistogramDefaultPercentiles(t *testing.T) {
	want := []string{"50th(us)", "90th(us)", "95th(us)", "99th(us)", "99.9th(us)", "99.99th(us)"}
	for _, value := range []string{"unset", "95,NaN", "-1", "101", "99,", "invalid"} {
		p := properties.NewProperties()
		if value != "unset" {
			p.Set(prop.MeasurementHistogramPercentiles, value)
		}
		if got := InitHistograms(p).header[7:]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %v", value, got)
		}
	}
}
