// Package pgcontrol reads physical cluster facts from a global/pg_control file, or from pg_controldata output.
package pgcontrol

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ydixken/pgcopydb-operator/internal/sentinel"
)

var walFileName = regexp.MustCompile(`^[0-9A-F]{24}$`)

// Data holds the checkpoint, on-disk layout and startup settings of a control file.
// State is the text that pg_controldata prints.
type Data struct {
	SystemIdentifier uint64
	State            string
	Timeline         uint32
	PrevTimeline     uint32
	CheckpointLSN    uint64
	RedoLSN          uint64
	RedoWALFile      string

	// Recovery of a cluster in state "shut down in recovery" must replay to this position.
	MinRecoveryLSN      uint64
	MinRecoveryTimeline uint32

	ControlVersion        uint32
	CatalogVersion        uint32
	MaxAlign              uint32
	BlockSize             uint32
	BlocksPerSegment      uint32
	WALBlockSize          uint32
	WALSegmentSize        uint32
	MaxIdentifierLength   uint32
	MaxIndexColumns       uint32
	MaxToastChunkSize     uint32
	LargeObjectChunkSize  uint32
	ChecksumVersion       uint32
	DateTimeStorage       string
	Float8ArgumentPassing string

	MaxConnections     uint32
	MaxWorkerProcesses uint32
	MaxWALSenders      uint32
	MaxPreparedXacts   uint32
	MaxLocksPerXact    uint32
}

// Parse reads stdout from pg_controldata with LC_ALL=C. The caller decides which states permit a copy.
func Parse(output string) (Data, error) {
	var d Data
	fields := map[string]func(string) bool{
		"Database system identifier":           decimal(&d.SystemIdentifier),
		"Database cluster state":               text(&d.State),
		"Latest checkpoint's TimeLineID":       decimal(&d.Timeline),
		"Latest checkpoint's PrevTimeLineID":   decimal(&d.PrevTimeline),
		"Minimum recovery ending location":     lsn(&d.MinRecoveryLSN),
		"Min recovery ending loc's timeline":   decimal(&d.MinRecoveryTimeline),
		"Latest checkpoint location":           lsn(&d.CheckpointLSN),
		"Latest checkpoint's REDO location":    lsn(&d.RedoLSN),
		"Latest checkpoint's REDO WAL file":    text(&d.RedoWALFile),
		"pg_control version number":            decimal(&d.ControlVersion),
		"Catalog version number":               decimal(&d.CatalogVersion),
		"Maximum data alignment":               decimal(&d.MaxAlign),
		"Database block size":                  decimal(&d.BlockSize),
		"Blocks per segment of large relation": decimal(&d.BlocksPerSegment),
		"WAL block size":                       decimal(&d.WALBlockSize),
		"Bytes per WAL segment":                decimal(&d.WALSegmentSize),
		"Maximum length of identifiers":        decimal(&d.MaxIdentifierLength),
		"Maximum columns in an index":          decimal(&d.MaxIndexColumns),
		"Maximum size of a TOAST chunk":        decimal(&d.MaxToastChunkSize),
		"Size of a large-object chunk":         decimal(&d.LargeObjectChunkSize),
		"Data page checksum version":           decimal(&d.ChecksumVersion),
		"Date/time type storage":               text(&d.DateTimeStorage),
		"Float8 argument passing":              text(&d.Float8ArgumentPassing),
		"max_connections setting":              decimal(&d.MaxConnections),
		"max_worker_processes setting":         decimal(&d.MaxWorkerProcesses),
		"max_wal_senders setting":              decimal(&d.MaxWALSenders),
		"max_prepared_xacts setting":           decimal(&d.MaxPreparedXacts),
		"max_locks_per_xact setting":           decimal(&d.MaxLocksPerXact),
	}
	for line := range strings.Lines(output) {
		name, value, _ := strings.Cut(line, ":")
		name = strings.TrimSpace(name)
		set, known := fields[name]
		if !known {
			continue
		}
		if set == nil {
			return Data{}, fmt.Errorf("duplicate pg_controldata field %q", name)
		}
		if !set(strings.TrimSpace(value)) {
			return Data{}, fmt.Errorf("invalid pg_controldata field %q", name)
		}
		fields[name] = nil
	}
	var missing []string
	for name, set := range fields {
		if set != nil {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return Data{}, fmt.Errorf("missing pg_controldata fields: %s", strings.Join(missing, ", "))
	}
	if !walFileName.MatchString(d.RedoWALFile) {
		return Data{}, fmt.Errorf("invalid REDO WAL file name")
	}
	return d, nil
}

func text(dst *string) func(string) bool {
	return func(value string) bool {
		*dst = value
		return value != ""
	}
}

func decimal[T uint32 | uint64](dst *T) func(string) bool {
	return func(value string) bool {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || n > uint64(^T(0)) {
			return false
		}
		*dst = T(n)
		return true
	}
}

func lsn(dst *uint64) func(string) bool {
	return func(value string) bool {
		n, err := sentinel.ParseLSN(value)
		*dst = n
		return err == nil
	}
}
