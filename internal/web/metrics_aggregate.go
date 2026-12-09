package web

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// GET /metrics of the console is the one Prometheus endpoint of a Strand installation: the backup metrics
// of the console itself and the metrics of every pipeline, read from each pipeline's own /metrics
// (observability.metrics, usually loopback only) when the console is scraped. A series without a
// "pipeline" label (Go runtime, process) gets the pipeline's name, so the pipelines do not collide.
// strand_web_pipeline_metrics_up says which pipelines answered.

const (
	pipelineMetricsTimeout  = 3 * time.Second
	pipelineMetricsParallel = 8
	pipelineMetricsMaxBytes = 16 << 20
)

var pipelineMetricsClient = &http.Client{Timeout: pipelineMetricsTimeout}

type pipelineScrape struct {
	name     string
	fams     map[string]*dto.MetricFamily
	err      error
	duration time.Duration
}

// scrapePipelineMetrics reads /metrics of every pipeline that has one, in parallel, sorted by name.
func (s *Server) scrapePipelineMetrics(ctx context.Context) []pipelineScrape {
	var out []pipelineScrape
	var urls, socks, ids []string
	for _, p := range s.reg.List() {
		u, sock := p.MetricsURL(), p.AdminSocket()
		if u != "" || sock != "" {
			out = append(out, pipelineScrape{name: p.Name})
			urls, socks, ids = append(urls, u), append(socks, sock), append(ids, pipelineIDOf(p))
		}
	}
	sem := make(chan struct{}, pipelineMetricsParallel)
	var wg sync.WaitGroup
	for i := range out {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			start := time.Now()
			out[i].fams, out[i].err = s.pipelineFamilies(ctx, socks[i], urls[i], ids[i])
			out[i].duration = time.Since(start)
		}(i)
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// pipelineFamilies reads a pipeline's metrics over its admin socket (no port needed), or from its own
// /metrics (observability.metrics) when the socket has no metrics command (an older binary).
func (s *Server) pipelineFamilies(ctx context.Context, sock, url, id string) (map[string]*dto.MetricFamily, error) {
	if sock != "" {
		// One deadline for the socket (and the HTTP fallback): a hung pipeline costs one timeout.
		ctx, cancel := context.WithTimeout(ctx, pipelineMetricsTimeout)
		defer cancel()
		c := s.Sampler().Dial(sock)
		if top, err := c.Top(ctx); err == nil && top != nil && top.PipelineID != "" && top.PipelineID != id {
			return nil, fmt.Errorf("the admin socket %s answers for pipeline %q", sock, top.PipelineID)
		}
		text, err := pipelineMetricsText(ctx, c)
		switch {
		case err == nil:
			if len(text) > pipelineMetricsMaxBytes {
				return nil, fmt.Errorf("metrics larger than %d bytes", pipelineMetricsMaxBytes)
			}
			var p expfmt.TextParser
			return p.TextToMetricFamilies(strings.NewReader(text))
		case !errors.Is(err, errNoMetricsCommand) || url == "":
			return nil, err
		}
		return fetchPromFamilies(ctx, url)
	}
	if url == "" {
		return nil, errors.New("no admin socket and no metrics address")
	}
	return fetchPromFamilies(ctx, url)
}

func fetchPromFamilies(ctx context.Context, url string) (map[string]*dto.MetricFamily, error) {
	ctx, cancel := context.WithTimeout(ctx, pipelineMetricsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := pipelineMetricsClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var p expfmt.TextParser
	return p.TextToMetricFamilies(io.LimitReader(resp.Body, pipelineMetricsMaxBytes))
}

// mergePipelineFamilies combines the families of all pipelines: one family per name (a pipeline whose
// family has another type than the first one seen is left out of it), every series labelled with its
// pipeline. Families the console produces itself are not taken from pipelines.
func mergePipelineFamilies(scrapes []pipelineScrape) []*dto.MetricFamily {
	merged := map[string]*dto.MetricFamily{}
	for _, sc := range scrapes {
		names := make([]string, 0, len(sc.fams))
		for n := range sc.fams {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			if strings.HasPrefix(n, "strand_backup_") || strings.HasPrefix(n, "strand_web_") {
				continue
			}
			f := sc.fams[n]
			m, ok := merged[n]
			if !ok {
				m = &dto.MetricFamily{Name: f.Name, Help: f.Help, Type: f.Type}
				merged[n] = m
			} else if m.GetType() != f.GetType() {
				continue
			}
			// The families were parsed for this scrape only: labelled in place.
			for _, metric := range f.Metric {
				if !hasLabel(metric, "pipeline") {
					name, value := "pipeline", sc.name
					metric.Label = append(metric.Label, &dto.LabelPair{Name: &name, Value: &value})
					sort.Slice(metric.Label, func(i, j int) bool { return metric.Label[i].GetName() < metric.Label[j].GetName() })
				}
				m.Metric = append(m.Metric, metric)
			}
		}
	}
	out := make([]*dto.MetricFamily, 0, len(merged))
	for _, f := range merged {
		if len(f.Metric) > 0 {
			out = append(out, f)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return out
}

func hasLabel(m *dto.Metric, name string) bool {
	for _, l := range m.Label {
		if l.GetName() == name {
			return true
		}
	}
	return false
}

// writePipelineMetrics appends the pipelines' metrics and the scrape status of each pipeline.
func (s *Server) writePipelineMetrics(ctx context.Context, w io.Writer) {
	scrapes := s.scrapePipelineMetrics(ctx)
	fmt.Fprintf(w, "# HELP strand_web_pipeline_metrics_up 1 when the pipeline's /metrics answered this scrape, 0 otherwise (stopped, unreachable).\n# TYPE strand_web_pipeline_metrics_up gauge\n")
	for _, sc := range scrapes {
		up := 1
		if sc.err != nil {
			up = 0
		}
		fmt.Fprintf(w, "strand_web_pipeline_metrics_up{pipeline=\"%s\"} %d\n", promLabel(sc.name), up)
	}
	fmt.Fprintf(w, "# HELP strand_web_pipeline_metrics_scrape_seconds Time taken to read the pipeline's /metrics.\n# TYPE strand_web_pipeline_metrics_scrape_seconds gauge\n")
	for _, sc := range scrapes {
		fmt.Fprintf(w, "strand_web_pipeline_metrics_scrape_seconds{pipeline=\"%s\"} %.3f\n", promLabel(sc.name), sc.duration.Seconds())
	}
	for _, sc := range scrapes {
		if sc.err != nil {
			s.log.Debug("pipeline metrics not read", "pipeline", sc.name, "error", sc.err)
		}
	}
	for _, f := range mergePipelineFamilies(scrapes) {
		if _, err := expfmt.MetricFamilyToText(w, f); err != nil {
			return
		}
	}
}
