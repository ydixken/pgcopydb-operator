/*
Copyright 2026 pgcopydb-operator contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package send

import (
	"fmt"
	"os"
	"strings"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
)

// wanted says if a start of the copy can need a name at the top of the WAL
// directory: a segment file from the REDO segment up, or a timeline history file.
// The timeline of a segment plays no part, because a start may follow any of them.
func wanted(name string, redoSegment uint64, segmentSize uint32) bool {
	if _, segment, ok := pgcontrol.ParseWALFileName(name, segmentSize); ok {
		return segment >= redoSegment
	}
	return strings.HasSuffix(name, ".history")
}

// selection reads the names at the top of the WAL directory and returns the
// test for the ones that are in the copy. It reads nothing below the top.
func selection(dir string, d pgcontrol.Data) (func(name string) bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("send: the WAL directory: %w", err)
	}
	redo := d.RedoLSN / uint64(d.WALSegmentSize)
	take := map[string]bool{}
	for _, e := range entries {
		if !wanted(e.Name(), redo, d.WALSegmentSize) {
			continue
		}
		// A link or a directory with such a name would be lost in silence.
		if !e.Type().IsRegular() {
			return nil, fmt.Errorf("send: %s in the WAL directory is not a regular file", e.Name())
		}
		take[e.Name()] = true
	}
	return func(name string) bool { return take[name] }, nil
}

// present says if names hold a segment under the timeline or a later one.
// A file of an earlier timeline ends before the position that the caller needs.
func present(names []string, segmentSize uint32, segment uint64, timeline uint32) bool {
	for _, name := range names {
		if tli, seg, ok := pgcontrol.ParseWALFileName(name, segmentSize); ok && seg == segment && tli >= timeline {
			return true
		}
	}
	return false
}

// checkWAL fails when the copy lacks a segment without which the target cannot
// start. names are the files of root pgwal: a path below its top is never the
// name of a segment. A gap between the two segments is not looked for.
func checkWAL(d pgcontrol.Data, names []string) error {
	size := d.WALSegmentSize
	if !present(names, size, d.RedoLSN/uint64(size), d.Timeline) {
		return fmt.Errorf("send: the WAL directory holds no segment %s: the REDO segment of the latest checkpoint is missing",
			pgcontrol.WALFileName(d.Timeline, d.RedoLSN, size))
	}
	if d.State != pgcontrol.StateShutDownInRecovery || d.MinRecoveryLSN == 0 {
		return nil
	}
	// The minimum recovery point is the end of a record: on a segment boundary it belongs to the segment before.
	end := d.MinRecoveryLSN - 1
	if !present(names, size, end/uint64(size), d.MinRecoveryTimeline) {
		return fmt.Errorf("send: the WAL directory holds no segment %s: the segment of the minimum recovery point is missing",
			pgcontrol.WALFileName(d.MinRecoveryTimeline, end, size))
	}
	return nil
}
