// Package datadog renders Datadog dashboards and monitors from golphin
// monitoring.MetricGroups, mirroring the widget layout of Koffee's
// koffee-monitoring-datadog. The output is the raw JSON accepted by the Datadog
// API / Terraform — the framework only renders, it never applies.
package datadog

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gustavogitzel/golphin/monitoring"
)

// Options controls the rendered resources.
type Options struct {
	// Service is the Datadog service name (used as the `service:` tag filter and
	// in titles).
	Service string
	// Notifications is the @-mention list for monitors (e.g. "@slack-team").
	Notifications string
}

// Dashboard is the subset of the Datadog dashboard JSON the generator emits.
type Dashboard struct {
	Title             string        `json:"title"`
	Description       string        `json:"description"`
	LayoutType        string        `json:"layout_type"`
	Widgets           []groupWidget `json:"widgets"`
	TemplateVariables []TemplateVar `json:"template_variables"`
	NotifyList        []string      `json:"notify_list,omitempty"`
}

// groupWidget is a "group" widget: a titled section containing the widgets of
// one module.
type groupWidget struct {
	Definition groupDefinition `json:"definition"`
	Layout     Layout          `json:"layout"`
}

type groupDefinition struct {
	Type       string `json:"type"`
	Title      string `json:"title"`
	LayoutType string `json:"layout_type"`
	ShowTitle  bool   `json:"show_title"`
	Widgets    []any  `json:"widgets"`
}

// TemplateVar is a dashboard template variable.
type TemplateVar struct {
	Name    string `json:"name"`
	Prefix  string `json:"prefix,omitempty"`
	Default string `json:"default,omitempty"`
}

// Widget is one timeseries widget.
type Widget struct {
	Definition Definition `json:"definition"`
	Layout     Layout     `json:"layout"`
}

// Definition is a timeseries widget definition.
type Definition struct {
	Type     string    `json:"type"`
	Title    string    `json:"title"`
	Requests []Request `json:"requests"`
}

// Request is a timeseries request (queries + formulas).
type Request struct {
	Queries        []Query   `json:"queries"`
	Formulas       []Formula `json:"formulas"`
	ResponseFormat string    `json:"response_format"`
	Style          Style     `json:"style"`
	DisplayType    string    `json:"display_type,omitempty"`
}

// Query is a Datadog metric query.
type Query struct {
	Name       string `json:"name"`
	DataSource string `json:"data_source"`
	Query      string `json:"query"`
	Aggregator string `json:"aggregator,omitempty"`
}

// Formula references a query by name.
type Formula struct {
	Formula string `json:"formula"`
	Alias   string `json:"alias,omitempty"`
}

// Style is the timeseries visual style.
type Style struct {
	Palette   string `json:"palette"`
	LineType  string `json:"line_type"`
	LineWidth string `json:"line_width"`
}

// Layout positions a widget.
type Layout struct {
	X      int `json:"x"`
	Y      int `json:"y"`
	Width  int `json:"width"`
	Height int `json:"height"`
}

// tableWidget is a query-table widget (summary table).
type tableWidget struct {
	Definition tableDefinition `json:"definition"`
	Layout     Layout          `json:"layout"`
}

type tableDefinition struct {
	Type         string         `json:"type"`
	Title        string         `json:"title"`
	Requests     []tableRequest `json:"requests"`
	HasSearchBar string         `json:"has_search_bar"`
}

type tableRequest struct {
	Queries        []Query        `json:"queries"`
	Formulas       []tableFormula `json:"formulas"`
	ResponseFormat string         `json:"response_format"`
}

type tableFormula struct {
	Formula         string `json:"formula"`
	Alias           string `json:"alias"`
	CellDisplayMode string `json:"cell_display_mode,omitempty"`
}

// RenderDashboard renders one dashboard per service: a "group" section per
// module. Each section mirrors Koffee's layout: `<noun> and errors`, `<noun> by
// <entity>`, errors by type, errors by entity, latency, p50–p99 latency by
// entity, and a summary table.
func RenderDashboard(groups []monitoring.MetricGroup, opts Options) ([]byte, error) {
	var sections []groupWidget
	y := 0
	for _, g := range groups {
		height := 4
		sections = append(sections, groupWidget{
			Definition: groupDefinition{
				Type:       "group",
				Title:      g.Title,
				LayoutType: "ordered",
				ShowTitle:  true,
				Widgets:    moduleWidgets(g, opts.Service),
			},
			Layout: Layout{X: 0, Y: y, Width: 12, Height: height},
		})
		y += height
	}

	d := Dashboard{
		Title:       fmt.Sprintf("golphin — %s", opts.Service),
		Description: "golphin framework metrics — auto-generated",
		LayoutType:  "ordered",
		Widgets:     sections,
		TemplateVariables: []TemplateVar{
			{Name: "service", Prefix: "service", Default: opts.Service},
		},
	}
	return marshal(d)
}

// moduleWidgets renders the widgets of one module, laid out vertically within
// its group section.
func moduleWidgets(group monitoring.MetricGroup, service string) []any {
	total := totalCounters(group.Metrics)
	failed := failedCounters(group.Metrics)
	timers := metricsOfKind(group.Metrics, monitoring.Timer)
	entity := monitoring.EntityLabelFor(group.ID)
	noun := monitoring.NounFor(group.ID)

	var widgets []any
	y := 0

	if len(total) > 0 {
		widgets = append(widgets, throughputAndErrorsWidget(noun, total, failed, service, y))
		y += 3
	}
	if len(total) > 0 && entity != "" {
		widgets = append(widgets, totalByEntityWidget(noun, total, service, entity, y))
		y += 3
	}
	if len(failed) > 0 {
		widgets = append(widgets, errorByTypeWidget(failed, service, y))
		y += 3
	}
	if len(failed) > 0 && entity != "" {
		widgets = append(widgets, errorByEntityWidget(failed, service, entity, y))
		y += 3
	}
	if gauges := metricsOfKind(group.Metrics, monitoring.Gauge); len(gauges) > 0 {
		widgets = append(widgets, gaugeWidget(gauges, service, entity, y))
		y += 3
	}
	if len(timers) > 0 {
		widgets = append(widgets, latencyWidget(timers, service, y))
		y += 3
	}
	if len(timers) > 0 && entity != "" {
		for _, p := range []string{"p50", "p75", "p90", "p95", "p99"} {
			widgets = append(widgets, latencyByEntityWidget(p, timers, service, entity, y))
			y += 3
		}
	}
	if len(total) > 0 {
		widgets = append(widgets, summaryTableWidget(noun, total, failed, service, entity, y))
	}
	return widgets
}

// RenderMonitor renders one error-rate monitor for a group: it alerts when any
// `*.failed.counter` / `*.total.counter` ratio crosses the threshold.
func RenderMonitor(group monitoring.MetricGroup, opts Options) ([]byte, error) {
	failed := failedCounters(group.Metrics)
	total := totalCounters(group.Metrics)
	if len(failed) == 0 || len(total) == 0 {
		return nil, fmt.Errorf("monitoring: group %q has no total/failed counters for an error-rate monitor", group.ID)
	}

	failedQuery := sumQuery(metricNames(failed), opts.Service, false)
	totalQuery := sumQuery(metricNames(total), opts.Service, false)

	monitor := monitor{
		Name:    fmt.Sprintf("[golphin] %s error rate", group.Title),
		Type:    "query alert",
		Query:   fmt.Sprintf("avg(last_5m):((%s) / (%s)) * 100 > 1", failedQuery, totalQuery),
		Message: fmt.Sprintf("{{#is_alert}}%s error rate above threshold{{/is_alert}}\n\n%s", group.Title, opts.Notifications),
		Tags:    []string{"golphin", group.ID, "service:" + opts.Service},
		Options: monitorOptions{
			Thresholds:   monitorThresholds{Critical: 1, Warning: 0.5},
			NotifyNoData: false,
		},
	}
	return marshal(monitor)
}

// monitor is the subset of the Datadog monitor JSON the generator emits.
type monitor struct {
	Name    string         `json:"name"`
	Type    string         `json:"type"`
	Query   string         `json:"query"`
	Message string         `json:"message"`
	Tags    []string       `json:"tags"`
	Options monitorOptions `json:"options"`
}

type monitorOptions struct {
	Thresholds   monitorThresholds `json:"thresholds"`
	NotifyNoData bool              `json:"notify_no_data"`
}

type monitorThresholds struct {
	Critical float64 `json:"critical"`
	Warning  float64 `json:"warning"`
}

// marshal renders v as indented JSON without HTML-escaping (<, >, &), so the
// Datadog query thresholds stay readable.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func metricsOfKind(metrics []monitoring.Metric, kind monitoring.MetricKind) []monitoring.Metric {
	var out []monitoring.Metric
	for _, m := range metrics {
		if m.Kind == kind {
			out = append(out, m)
		}
	}
	return out
}

func failedCounters(metrics []monitoring.Metric) []monitoring.Metric {
	var out []monitoring.Metric
	for _, m := range metrics {
		if m.Kind == monitoring.Counter && strings.HasSuffix(m.Name, ".failed.counter") {
			out = append(out, m)
		}
	}
	return out
}

func totalCounters(metrics []monitoring.Metric) []monitoring.Metric {
	var out []monitoring.Metric
	for _, m := range metrics {
		if m.Kind == monitoring.Counter && strings.HasSuffix(m.Name, ".total.counter") {
			out = append(out, m)
		}
	}
	return out
}

func metricNames(metrics []monitoring.Metric) []string {
	out := make([]string, len(metrics))
	for i, m := range metrics {
		out[i] = m.Name
	}
	return out
}

// sumQuery builds a sum over multiple metrics filtered by service, as_count.
func sumQuery(names []string, service string, asCount bool) string {
	exprs := make([]string, len(names))
	for i, n := range names {
		exprs[i] = fmt.Sprintf("sum:%s{service:%s}", n, service)
	}
	joined := strings.Join(exprs, " + ")
	if asCount {
		return joined + ".as_count()"
	}
	return joined
}

// sumQueryBy builds a sum: query for a single metric grouped by a label.
func sumQueryBy(name, service, label string) string {
	return fmt.Sprintf("sum:%s{service:%s} by {%s}.as_count()", name, service, label)
}

// sumGroupedBy builds a sum over multiple metrics grouped by a label.
func sumGroupedBy(names []string, service, label string) string {
	exprs := make([]string, len(names))
	for i, n := range names {
		exprs[i] = fmt.Sprintf("sum:%s{service:%s}", n, service)
	}
	return fmt.Sprintf("(%s) by {%s}.as_count()", strings.Join(exprs, " + "), label)
}

// percentileQuery builds a percentile query (optionally grouped by a label).
func percentileQuery(name, service, percentile, label string) string {
	q := fmt.Sprintf("%s:%s{service:%s}", percentile, name, service)
	if label != "" {
		q += fmt.Sprintf(" by {%s}", label)
	}
	return q
}

// throughputAndErrorsWidget builds "<noun> and Errors": two requests — one for
// the total counters, one for the failed counters.
func throughputAndErrorsWidget(noun string, total, failed []monitoring.Metric, service string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(total)),
		Formulas:       make([]Formula, len(total)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "dog_classic", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "bars",
	}
	for i, m := range total {
		q := fmt.Sprintf("query%d", i+1)
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: sumQuery([]string{m.Name}, service, true)}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}

	requests := []Request{req}
	if len(failed) > 0 {
		errReq := Request{
			Queries:        make([]Query, len(failed)),
			Formulas:       make([]Formula, len(failed)),
			ResponseFormat: "timeseries",
			Style:          Style{Palette: "warm", LineType: "solid", LineWidth: "normal"},
			DisplayType:    "bars",
		}
		for i, m := range failed {
			q := fmt.Sprintf("query%d", i+1)
			errReq.Queries[i] = Query{Name: q, DataSource: "metrics", Query: sumQuery([]string{m.Name}, service, true)}
			errReq.Formulas[i] = Formula{Formula: q, Alias: m.Title}
		}
		requests = append(requests, errReq)
	}

	return Widget{
		Definition: Definition{Type: "timeseries", Title: fmt.Sprintf("%s and Errors", noun), Requests: requests},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// totalByEntityWidget builds "<noun> by <entity>" — total counters grouped by
// entity.
func totalByEntityWidget(noun string, total []monitoring.Metric, service, entity string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(total)),
		Formulas:       make([]Formula, len(total)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "dog_classic", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "bars",
	}
	for i, m := range total {
		q := fmt.Sprintf("query%d", i+1)
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: sumQueryBy(m.Name, service, entity)}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: fmt.Sprintf("%s by %s", noun, entity), Requests: []Request{req}},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// errorByTypeWidget builds "Errors by Type" — failed counters by errorType.
func errorByTypeWidget(failed []monitoring.Metric, service string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(failed)),
		Formulas:       make([]Formula, len(failed)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "warm", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "bars",
	}
	for i, m := range failed {
		q := fmt.Sprintf("query%d", i+1)
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: sumQueryBy(m.Name, service, "errorType")}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: "Errors by Type", Requests: []Request{req}},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// errorByEntityWidget builds "Errors by <entity>" — failed counters by entity.
func errorByEntityWidget(failed []monitoring.Metric, service, entity string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(failed)),
		Formulas:       make([]Formula, len(failed)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "warm", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "bars",
	}
	for i, m := range failed {
		q := fmt.Sprintf("query%d", i+1)
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: sumQueryBy(m.Name, service, entity)}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: fmt.Sprintf("Errors by %s", entity), Requests: []Request{req}},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// latencyWidget builds "Latency" — p50/p75/p90/p95/p99 for each timer.
func latencyWidget(timers []monitoring.Metric, service string, y int) Widget {
	percentiles := []string{"p50", "p75", "p90", "p95", "p99"}
	var requests []Request
	for _, m := range timers {
		req := Request{
			Queries:        make([]Query, len(percentiles)),
			Formulas:       make([]Formula, len(percentiles)),
			ResponseFormat: "timeseries",
			Style:          Style{Palette: "dog_classic", LineType: "solid", LineWidth: "normal"},
			DisplayType:    "line",
		}
		for i, p := range percentiles {
			q := fmt.Sprintf("query%d", i+1)
			req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: percentileQuery(m.Name, service, p, ""), Aggregator: "percentile"}
			req.Formulas[i] = Formula{Formula: q, Alias: fmt.Sprintf("%s %s", p, m.Title)}
		}
		requests = append(requests, req)
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: "Latency", Requests: requests},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// latencyByEntityWidget builds "<p> Latency by <entity>" for one percentile.
func latencyByEntityWidget(p string, timers []monitoring.Metric, service, entity string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(timers)),
		Formulas:       make([]Formula, len(timers)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "dog_classic", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "line",
	}
	for i, m := range timers {
		q := fmt.Sprintf("query%d", i+1)
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: percentileQuery(m.Name, service, p, entity), Aggregator: "percentile"}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: fmt.Sprintf("%s Latency by %s", p, entity), Requests: []Request{req}},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// gaugeWidget builds "Gauges" — the group's gauges, optionally grouped by
// entity.
func gaugeWidget(gauges []monitoring.Metric, service, entity string, y int) Widget {
	req := Request{
		Queries:        make([]Query, len(gauges)),
		Formulas:       make([]Formula, len(gauges)),
		ResponseFormat: "timeseries",
		Style:          Style{Palette: "dog_classic", LineType: "solid", LineWidth: "normal"},
		DisplayType:    "line",
	}
	for i, m := range gauges {
		q := fmt.Sprintf("query%d", i+1)
		query := fmt.Sprintf("avg:%s{service:%s}", m.Name, service)
		if entity != "" {
			query = fmt.Sprintf("avg:%s{service:%s} by {%s}", m.Name, service, entity)
		}
		req.Queries[i] = Query{Name: q, DataSource: "metrics", Query: query}
		req.Formulas[i] = Formula{Formula: q, Alias: m.Title}
	}
	return Widget{
		Definition: Definition{Type: "timeseries", Title: "Gauges", Requests: []Request{req}},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}

// summaryTableWidget builds "<noun> Summary" — a query-table with total, errors
// and error rate per entity.
func summaryTableWidget(noun string, total, failed []monitoring.Metric, service, entity string, y int) tableWidget {
	req := tableRequest{Queries: []Query{}, Formulas: []tableFormula{}, ResponseFormat: "scalar"}
	nextQuery := 1
	addQuery := func(names []string, byEntity bool) string {
		q := fmt.Sprintf("query%d", nextQuery)
		nextQuery++
		var query string
		if byEntity && entity != "" {
			query = sumGroupedBy(names, service, entity)
		} else {
			query = sumQuery(names, service, true)
		}
		req.Queries = append(req.Queries, Query{Name: q, DataSource: "metrics", Query: query, Aggregator: "sum"})
		return q
	}

	totalQ := addQuery(metricNames(total), true)
	req.Formulas = append(req.Formulas, tableFormula{Formula: totalQ, Alias: "Total", CellDisplayMode: "bar"})

	if len(failed) > 0 {
		failedQ := addQuery(metricNames(failed), true)
		req.Formulas = append(req.Formulas, tableFormula{Formula: failedQ, Alias: "Errors", CellDisplayMode: "bar"})
		req.Formulas = append(req.Formulas, tableFormula{Formula: fmt.Sprintf("(%s / %s) * 100", failedQ, totalQ), Alias: "Error Rate", CellDisplayMode: "bar"})
	}

	return tableWidget{
		Definition: tableDefinition{Type: "query_table", Title: fmt.Sprintf("%s Summary", noun), Requests: []tableRequest{req}, HasSearchBar: "always"},
		Layout:     Layout{X: 0, Y: y, Width: 12, Height: 3},
	}
}
