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
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
)

const (
	mib = 1 << 20
	gib = 1 << 30

	// The segments around the position 2/FF000028 with 16 MiB segments, by timeline.
	// The next segment is the first of log 3, and it holds the position 3/50D578.
	redoFF   = "0000000100000002000000FF"
	redoFF2  = "0000000200000002000000FF"
	redoFF3  = "0000000300000002000000FF"
	next300  = "000000010000000300000000"
	next3002 = "000000020000000300000000"
	next3003 = "000000030000000300000000"
	after301 = "000000010000000300000001"
)

// The names are written out, so the table does not rest on the helper that the code uses.
func TestWanted(t *testing.T) {
	for _, tc := range []struct {
		size uint32
		redo uint64
		name string
		want bool
	}{
		// 16 MiB, REDO at 2/FF000028: the last segment of log 2.
		{16 * mib, 0x2_FF00_0028, redoFF, true},
		{16 * mib, 0x2_FF00_0028, redoFF2, true},
		{16 * mib, 0x2_FF00_0028, redoFF3, true},
		{16 * mib, 0x2_FF00_0028, "0000000100000002000000FE", false},
		{16 * mib, 0x2_FF00_0028, "0000000200000002000000FE", false},
		{16 * mib, 0x2_FF00_0028, "0000000300000002000000FE", false},
		{16 * mib, 0x2_FF00_0028, "0000000100000001000000FF", false},
		{16 * mib, 0x2_FF00_0028, next300, true},
		{16 * mib, 0x2_FF00_0028, next3002, true},
		{16 * mib, 0x2_FF00_0028, after301, true},
		{16 * mib, 0x2_FF00_0028, "0000000100000004000000AB", true},
		{16 * mib, 0x2_FF00_0028, history, true},
		{16 * mib, 0x2_FF00_0028, "00000003.history", true},
		{16 * mib, 0x2_FF00_0028, redoFF2 + ".partial", false},
		{16 * mib, 0x2_FF00_0028, redoFF + ".00000028.backup", false},
		{16 * mib, 0x2_FF00_0028, "archive_status", false},
		{16 * mib, 0x2_FF00_0028, "summaries", false},
		{16 * mib, 0x2_FF00_0028, "xlogtemp.4711", false},
		{16 * mib, 0x2_FF00_0028, "00000002.history.tmp", false},
		{16 * mib, 0x2_FF00_0028, "0000000100000002000000ff", false},
		{16 * mib, 0x2_FF00_0028, "000000010000000300000100", false},
		{16 * mib, 0x2_FF00_0028, "000000010000000300000FFF", false},
		{16 * mib, 0x2_FF00_0028, "0000000100000002000000F", false},
		{16 * mib, 0x2_FF00_0028, "0000000100000002000000FF0", false},
		// A position on a segment boundary belongs to the segment that starts there.
		{16 * mib, 0x3_0000_0000, redoFF, false},
		{16 * mib, 0x3_0000_0000, next300, true},

		// 1 MiB, REDO at B/F0F618: 4096 segments in a log.
		{1 * mib, 0xB_00F0_F618, "000000010000000B0000000F", true},
		{1 * mib, 0xB_00F0_F618, "000000020000000B0000000F", true},
		{1 * mib, 0xB_00F0_F618, "000000010000000B0000000E", false},
		{1 * mib, 0xB_00F0_F618, "000000020000000B0000000E", false},
		{1 * mib, 0xB_00F0_F618, "000000010000000A00000FFF", false},
		{1 * mib, 0xB_00F0_F618, "000000010000000B00000010", true},
		{1 * mib, 0xB_00F0_F618, "000000010000000B00000FFF", true},
		{1 * mib, 0xB_00F0_F618, "000000010000000C00000000", true},
		{1 * mib, 0xB_00F0_F618, "000000010000000B00001000", false},
		{1 * mib, 0xB_00F0_F618, history, true},

		// 1 GiB, REDO at 2/C0000028: 4 segments in a log.
		{1 * gib, 0x2_C000_0028, "000000010000000200000003", true},
		{1 * gib, 0x2_C000_0028, "000000020000000200000003", true},
		{1 * gib, 0x2_C000_0028, "000000010000000200000002", false},
		{1 * gib, 0x2_C000_0028, "000000010000000100000003", false},
		{1 * gib, 0x2_C000_0028, "000000010000000300000000", true},
		{1 * gib, 0x2_C000_0028, "000000010000000200000004", false},
		{1 * gib, 0x2_C000_0028, "000000010000000200000003.partial", false},
		{1 * gib, 0x2_C000_0028, "00000004.history", true},
	} {
		if got := wanted(tc.name, tc.redo/uint64(tc.size), tc.size); got != tc.want {
			t.Errorf("segment size %d, REDO %X/%X: wanted(%q) = %v, want %v", tc.size, tc.redo>>32, uint32(tc.redo), tc.name, got, tc.want)
		}
	}
}

func TestCheckWAL(t *testing.T) {
	const (
		noRedo     = "send: the WAL directory holds no segment " + redoFF2 + ": the REDO segment of the latest checkpoint is missing"
		noRecovery = "send: the WAL directory holds no segment %s: the segment of the minimum recovery point is missing"
	)
	// The checkpoint is on timeline 2, in the last segment of log 2.
	stopped := pgcontrol.Data{State: pgcontrol.StateShutDown, Timeline: 2, RedoLSN: 0x2_FF00_0028, WALSegmentSize: 16 * mib}
	// A standby on timeline 1 that replayed up to 3/50D578.
	standby := pgcontrol.Data{
		State: pgcontrol.StateShutDownInRecovery, Timeline: 1, RedoLSN: 0x2_FF00_0028, WALSegmentSize: 16 * mib,
		MinRecoveryLSN: 0x3_0050_D578, MinRecoveryTimeline: 1,
	}
	with := func(d pgcontrol.Data, change func(*pgcontrol.Data)) pgcontrol.Data {
		change(&d)
		return d
	}
	recovery := func(name string) string { return fmt.Sprintf(noRecovery, name) }
	for name, tc := range map[string]struct {
		d     pgcontrol.Data
		names []string
		want  string
	}{
		"the REDO segment":                      {stopped, []string{redoFF2}, ""},
		"nothing":                               {stopped, nil, noRedo},
		"the REDO segment on a lower timeline":  {stopped, []string{redoFF}, noRedo},
		"the REDO segment on a higher timeline": {stopped, []string{redoFF3}, ""},
		"only the segments around it":           {stopped, []string{"0000000200000002000000FE", next3002}, noRedo},
		"only files that are no segment":        {stopped, []string{redoFF2 + ".partial", history}, noRedo},
		"a file below the top is not looked at": {stopped, []string{"archive_status/" + redoFF2}, noRedo},
		"the REDO segment with 1 MiB segments":  {with(stopped, func(d *pgcontrol.Data) { d.WALSegmentSize = mib }), []string{"000000020000000200000FF0"}, ""},
		"both segments of a standby":            {standby, []string{redoFF, next300}, ""},
		"no segment of the minimum recovery":    {standby, []string{redoFF}, recovery(next300)},
		"the segment after it is not the one":   {standby, []string{redoFF, after301}, recovery(next300)},
		"no REDO segment of a standby":          {standby, []string{next300}, "send: the WAL directory holds no segment " + redoFF + ": the REDO segment of the latest checkpoint is missing"},
		"a stopped primary has no such point":   {with(standby, func(d *pgcontrol.Data) { d.State = pgcontrol.StateShutDown }), []string{redoFF}, ""},
		"a standby without a recovery point":    {with(standby, func(d *pgcontrol.Data) { d.MinRecoveryLSN = 0 }), []string{redoFF}, ""},
		"the point is in the REDO segment":      {with(standby, func(d *pgcontrol.Data) { d.MinRecoveryLSN = 0x2_FF00_0100 }), []string{redoFF}, ""},
		"the point ends the REDO segment":       {with(standby, func(d *pgcontrol.Data) { d.MinRecoveryLSN = 0x3_0000_0000 }), []string{redoFF}, ""},
		"the point ends the next segment":       {with(standby, func(d *pgcontrol.Data) { d.MinRecoveryLSN = 0x3_0100_0000 }), []string{redoFF, next300}, ""},
		"the point ends a segment that is not there": {
			with(standby, func(d *pgcontrol.Data) { d.MinRecoveryLSN = 0x3_0100_0000 }), []string{redoFF, after301}, recovery(next300),
		},
		"the point is on a later timeline": {
			with(standby, func(d *pgcontrol.Data) { d.MinRecoveryTimeline = 2 }), []string{redoFF, next300}, recovery(next3002),
		},
		"the point and its segment on a later timeline": {
			with(standby, func(d *pgcontrol.Data) { d.MinRecoveryTimeline = 2 }), []string{redoFF, next3002}, "",
		},
		"the segment of the point on a timeline after it": {
			with(standby, func(d *pgcontrol.Data) { d.MinRecoveryTimeline = 2 }), []string{redoFF, next3003}, "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := checkWAL(tc.d, tc.names)
			if got := errText(err); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
