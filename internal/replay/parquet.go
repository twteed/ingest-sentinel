package replay

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// tlcColumns maps NYC TLC yellow-trip column names (lower-cased; the files
// are not consistent about case across years) to contract field names and
// target types.
var tlcColumns = map[string]struct {
	field string
	kind  valueKind
}{
	"vendorid":              {"vendor_id", kindInt},
	"tpep_pickup_datetime":  {"pickup_datetime", kindTime},
	"tpep_dropoff_datetime": {"dropoff_datetime", kindTime},
	"passenger_count":       {"passenger_count", kindInt},
	"trip_distance":         {"trip_distance", kindFloat},
	"ratecodeid":            {"ratecode_id", kindInt},
	"store_and_fwd_flag":    {"store_and_fwd_flag", kindString},
	"pulocationid":          {"pu_location_id", kindInt},
	"dolocationid":          {"do_location_id", kindInt},
	"payment_type":          {"payment_type", kindInt},
	"fare_amount":           {"fare_amount", kindFloat},
	"extra":                 {"extra", kindFloat},
	"mta_tax":               {"mta_tax", kindFloat},
	"tip_amount":            {"tip_amount", kindFloat},
	"tolls_amount":          {"tolls_amount", kindFloat},
	"improvement_surcharge": {"improvement_surcharge", kindFloat},
	"total_amount":          {"total_amount", kindFloat},
	"congestion_surcharge":  {"congestion_surcharge", kindFloat},
	"airport_fee":           {"airport_fee", kindFloat},
	"cbd_congestion_fee":    {"cbd_congestion_fee", kindFloat},
}

type valueKind int

const (
	kindInt valueKind = iota
	kindFloat
	kindString
	kindTime
)

// column describes how to convert one parquet leaf column.
type column struct {
	field string
	kind  valueKind
	unit  time.Duration // timestamp unit, for kindTime
	naive bool          // timestamp is wall-clock time without a zone
}

// ParquetSource reads NYC TLC yellow-trip parquet files row by row and
// converts each row to a contract-shaped Event. Columns it does not know are
// ignored; known columns are converted by target type, so files from years
// that store integer columns as doubles still produce integers.
type ParquetSource struct {
	file   *os.File
	groups []parquet.RowGroup
	cols   []*column // indexed by leaf column index; nil for ignored columns
	loc    *time.Location

	group int
	rows  parquet.Rows
	buf   []parquet.Row
	n, i  int
}

// OpenParquet opens a TLC parquet file. Naive (not UTC-adjusted) timestamps,
// which is how TLC stores pickup and dropoff times, are interpreted in loc.
func OpenParquet(path string, loc *time.Location) (*ParquetSource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open parquet: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("stat parquet: %w", err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("read parquet footer %s: %w", path, err)
	}
	cols, err := mapColumns(pf.Schema())
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("parquet %s: %w", path, err)
	}
	if loc == nil {
		loc = time.UTC
	}
	return &ParquetSource{
		file:   f,
		groups: pf.RowGroups(),
		cols:   cols,
		loc:    loc,
		buf:    make([]parquet.Row, 256),
	}, nil
}

func mapColumns(schema *parquet.Schema) ([]*column, error) {
	paths := schema.Columns()
	cols := make([]*column, len(paths))
	found := 0
	for _, path := range paths {
		if len(path) != 1 {
			continue // TLC files are flat
		}
		spec, ok := tlcColumns[strings.ToLower(path[0])]
		if !ok {
			continue
		}
		leaf, ok := schema.Lookup(path...)
		if !ok {
			continue
		}
		c := &column{field: spec.field, kind: spec.kind}
		if spec.kind == kindTime {
			ts, ok := timestampType(leaf.Node.Type())
			if !ok {
				return nil, fmt.Errorf("column %s: unsupported timestamp encoding %s", path[0], leaf.Node.Type())
			}
			c.unit = ts.Unit.Value.Duration()
			c.naive = !ts.IsAdjustedToUTC
		}
		cols[leaf.ColumnIndex] = c
		found++
	}
	if found == 0 {
		return nil, errors.New("no NYC TLC yellow-trip columns found")
	}
	return cols, nil
}

func timestampType(t parquet.Type) (*format.TimestampType, bool) {
	lt := t.LogicalType()
	if lt == nil {
		return nil, false
	}
	ts, ok := lt.Value.(*format.TimestampType)
	if !ok || ts.Unit.Value == nil {
		return nil, false
	}
	return ts, true
}

// Next implements Source.
func (s *ParquetSource) Next() (Event, error) {
	for s.i >= s.n {
		if err := s.fill(); err != nil {
			return nil, err
		}
	}
	row := s.buf[s.i]
	s.i++

	ev := make(Event, len(tlcColumns))
	for _, v := range row {
		idx := v.Column()
		if idx < 0 || idx >= len(s.cols) || s.cols[idx] == nil {
			continue
		}
		c := s.cols[idx]
		val, err := s.convert(c, v)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", c.field, err)
		}
		ev[c.field] = val
	}
	return ev, nil
}

// fill reads the next batch of rows, advancing through row groups.
func (s *ParquetSource) fill() error {
	for {
		if s.rows == nil {
			if s.group >= len(s.groups) {
				return io.EOF
			}
			s.rows = s.groups[s.group].Rows()
			s.group++
		}
		n, err := s.rows.ReadRows(s.buf)
		if n > 0 {
			s.n, s.i = n, 0
			if errors.Is(err, io.EOF) {
				err = s.closeRows()
			}
			return err
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read rows: %w", err)
		}
		if err := s.closeRows(); err != nil {
			return err
		}
	}
}

func (s *ParquetSource) closeRows() error {
	rows := s.rows
	s.rows = nil
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close row group: %w", err)
	}
	return nil
}

func (s *ParquetSource) convert(c *column, v parquet.Value) (any, error) {
	if v.IsNull() {
		return nil, nil
	}
	switch c.kind {
	case kindString:
		if v.Kind() != parquet.ByteArray {
			return nil, fmt.Errorf("want string, got %s", v.Kind())
		}
		return string(v.ByteArray()), nil
	case kindTime:
		if v.Kind() != parquet.Int64 {
			return nil, fmt.Errorf("want int64 timestamp, got %s", v.Kind())
		}
		t := time.Unix(0, 0).UTC().Add(time.Duration(v.Int64()) * c.unit)
		if c.naive {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), s.loc)
		}
		return t.Format(time.RFC3339), nil
	}

	var f float64
	switch v.Kind() {
	case parquet.Int32:
		f = float64(v.Int32())
	case parquet.Int64:
		f = float64(v.Int64())
	case parquet.Float:
		f = float64(v.Float())
	case parquet.Double:
		f = v.Double()
	default:
		return nil, fmt.Errorf("want number, got %s", v.Kind())
	}
	if c.kind == kindInt && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
		return int64(f), nil
	}
	// A non-integral value in an integer column is passed through as a float
	// so the contract, not the reader, decides what to do with it.
	return f, nil
}

// Close releases the file.
func (s *ParquetSource) Close() error {
	var errs []error
	if s.rows != nil {
		errs = append(errs, s.closeRows())
	}
	errs = append(errs, s.file.Close())
	return errors.Join(errs...)
}
