package queries

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// DefaultMaxLabelValueLength is the label limit RowSamples applies when it is given none.
const DefaultMaxLabelValueLength = 1024

// Label is one label of a sample.
type Label struct{ Key, Value string }

// Histogram is the value of a KindHistogram sample.
type Histogram struct {
	Bounds     []float64 // ascending upper bounds
	Cumulative []uint64  // cumulative count per bound
	Count      uint64
	Sum        float64
}

// Sample is one metric data point of a result row.
type Sample struct {
	Metric      string
	Description string
	Kind        Kind
	Labels      []Label // sorted by Key
	Value       float64 // unused for KindHistogram
	Histogram   *Histogram
	// Start is the start time of an Extra counter or histogram; zero means none. The snapshot ignores it.
	Start time.Time
}

// DropReason says why a row or a sample was not turned into a data point.
type DropReason string

// The reasons. The executor counts DropDuplicate; RowSamples never returns it.
const (
	DropConversion   DropReason = "conversion"
	DropLabel        DropReason = "label"
	DropLabelTooLong DropReason = "label_too_long"
	DropDuplicate    DropReason = "duplicate"
	// DropSeriesTotal is a sample of the producer's extra that limits.maxSeriesTotal has no room for.
	DropSeriesTotal DropReason = "series_total"
)

// ErrColumnMismatch is returned when the result has another number of columns than the mapping.
var ErrColumnMismatch = errors.New("result columns don't match the query mapping")

// CheckColumns requires the result to have exactly len(Columns) columns.
func (d *Definition) CheckColumns(columns []string) error {
	if len(columns) != len(d.Columns) {
		return fmt.Errorf("%w: %d in the result, %d in the mapping", ErrColumnMismatch, len(columns), len(d.Columns))
	}

	return nil
}

// RowSamples converts one row of database/sql-style values. A label failure drops the whole row;
// a value failure drops only that sample. A maxLabelValueLength of zero or less means
// DefaultMaxLabelValueLength.
func (d *Definition) RowSamples(
	columns []string, values []any, maxLabelValueLength int,
) (samples []Sample, dropped map[DropReason]int) {
	dropped = make(map[DropReason]int)

	byName := make(map[string]any, len(columns))
	for i, name := range columns {
		if i < len(values) {
			byName[name] = values[i]
		}
	}

	if maxLabelValueLength <= 0 {
		maxLabelValueLength = DefaultMaxLabelValueLength
	}
	labels, reason := d.rowLabels(byName, maxLabelValueLength)
	if reason != "" {
		dropped[reason]++

		return nil, dropped
	}

	for _, name := range d.sortedColumns() {
		column := d.Columns[name]
		if column.Role != RoleValue {
			continue
		}

		sample := Sample{
			Metric:      column.Metric,
			Description: column.Description,
			Kind:        column.Kind,
			Labels:      labels[:len(labels):len(labels)],
		}
		if column.Kind == KindHistogram {
			h, ok := histogramFrom(name, byName)
			if !ok {
				dropped[DropConversion]++

				continue
			}
			sample.Histogram = h
		} else {
			raw, present := byName[name]
			value, ok := columnValue(column, raw)
			if !present || !ok {
				dropped[DropConversion]++

				continue
			}
			sample.Value = value
		}
		samples = append(samples, sample)
	}

	return samples, dropped
}

// rowLabels reads the label columns by name, sorted by key. A value that is not valid UTF-8
// cannot be exported, so it drops the row.
func (d *Definition) rowLabels(byName map[string]any, maxLength int) ([]Label, DropReason) {
	if len(d.Labels) == 0 {
		return nil, ""
	}
	// The queries file's order decides which bad label names the drop.
	texts := make([]string, len(d.Labels))
	for i, name := range d.Labels {
		raw, present := byName[name]
		if !present {
			return nil, DropLabel
		}
		text, ok := toString(raw)
		if !ok || !utf8.ValidString(text) {
			return nil, DropLabel
		}
		if len(text) > maxLength {
			return nil, DropLabelTooLong
		}
		texts[i] = text
	}
	labels := make([]Label, 0, len(d.Labels))
	for _, i := range d.sortedLabels() {
		labels = append(labels, Label{Key: d.Labels[i], Value: texts[i]})
	}

	return labels, ""
}

// sortedColumns returns the keys of Columns sorted, computed once by Define unless d was built or changed without it.
func (d *Definition) sortedColumns() []string {
	if len(d.columnOrder) == len(d.Columns) {
		return d.columnOrder
	}
	return slices.Sorted(maps.Keys(d.Columns))
}

// sortedLabels returns the indexes of Labels in key order, computed once by Define unless d was built or changed
// without it.
func (d *Definition) sortedLabels() []int {
	if len(d.labelOrder) == len(d.Labels) {
		return d.labelOrder
	}
	return labelOrder(d.Labels)
}

// labelOrder returns the indexes of labels in key order.
func labelOrder(labels []string) []int {
	order := make([]int, len(labels))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(labels[a], labels[b]) })
	return order
}

func columnValue(column Column, raw any) (float64, bool) {
	switch column.Usage {
	case UsageMappedMetric:
		return mappedValue(column.Mapping, raw)
	case UsageDuration:
		return durationMillis(raw)
	case UsageCounter, UsageGauge:
		return toFloat(raw)
	case UsageHistogram, UsageLabel, UsageDiscard:
		return math.NaN(), false // not value columns
	}

	return math.NaN(), false
}
