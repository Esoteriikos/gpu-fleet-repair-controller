// Package dcgm scrapes a dcgm-exporter metrics page and groups the series
// by GPU index.
package dcgm

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// GPU holds one GPU's latest sample of every DCGM field.
type GPU struct {
	Index  string
	UUID   string
	Fields map[string]float64
}

// Sample is one scrape of one host.
type Sample struct {
	At   time.Time
	GPUs map[string]*GPU // by gpu label
}

// Indices lists the GPU indices seen, sorted.
func (s *Sample) Indices() []string {
	var out []string
	for k := range s.GPUs {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Scraper fetches metrics pages.
type Scraper struct{ HTTP *http.Client }

// New returns a scraper with a 10 second timeout.
func New() *Scraper { return &Scraper{HTTP: &http.Client{Timeout: 10 * time.Second}} }

// Scrape fetches and parses one endpoint. An empty page (NVML down) parses
// to a Sample with no GPUs and no error; a transport error is returned.
func (s *Scraper) Scrape(ctx context.Context, url string) (*Sample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("dcgm: HTTP %d from %s", resp.StatusCode, url)
	}
	return Parse(resp.Body)
}

// Parse reads Prometheus text format. Series without a gpu label, and MIG
// instance series, are skipped: rules work on whole GPUs.
func Parse(r io.Reader) (*Sample, error) {
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(r)
	if err != nil {
		return nil, fmt.Errorf("dcgm: parse: %w", err)
	}
	out := &Sample{At: time.Now(), GPUs: map[string]*GPU{}}
	for name, fam := range families {
		for _, m := range fam.Metric {
			idx, uuid, mig := "", "", false
			for _, l := range m.Label {
				switch l.GetName() {
				case "gpu":
					idx = l.GetValue()
				case "UUID", "uuid":
					uuid = l.GetValue()
				case "GPU_I_ID":
					mig = l.GetValue() != ""
				}
			}
			if idx == "" || mig {
				continue
			}
			g := out.GPUs[idx]
			if g == nil {
				g = &GPU{Index: idx, UUID: uuid, Fields: map[string]float64{}}
				out.GPUs[idx] = g
			}
			g.Fields[name] = value(m)
		}
	}
	return out, nil
}

func value(m *dto.Metric) float64 {
	switch {
	case m.Gauge != nil:
		return m.Gauge.GetValue()
	case m.Counter != nil:
		return m.Counter.GetValue()
	case m.Untyped != nil:
		return m.Untyped.GetValue()
	}
	return 0
}
