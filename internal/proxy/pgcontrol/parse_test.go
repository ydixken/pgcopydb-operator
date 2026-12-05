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

package pgcontrol

import (
	"os"
	"strings"
	"testing"
)

func sample(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestParseSamples(t *testing.T) {
	stopped := Data{
		SystemIdentifier: 7000000000000000001, State: "shut down",
		CheckpointLSN: 0x1_ABC000F0, RedoLSN: 0x1_ABC00010,
		RedoWALFile: "0000000200000001000000AB", Timeline: 2, PrevTimeline: 2,
		ControlVersion: 1700, CatalogVersion: 202406281,
		MaxAlign: 8, BlockSize: 8192, BlocksPerSegment: 131072,
		WALBlockSize: 8192, WALSegmentSize: 16777216, MaxIdentifierLength: 64,
		MaxIndexColumns: 32, MaxToastChunkSize: 1996, LargeObjectChunkSize: 2048,
		DateTimeStorage: "64-bit integers", Float8ArgumentPassing: "by value",
		MaxConnections: 100, MaxWorkerProcesses: 8, MaxWALSenders: 10,
		MaxPreparedXacts: 0, MaxLocksPerXact: 64, ChecksumVersion: 0,
	}
	running := stopped
	running.SystemIdentifier = 7000000000000000002
	running.State = inProduction
	running.CheckpointLSN = 0x2_34560100
	running.RedoLSN = 0x2_34560010
	running.RedoWALFile = "000000030000000200000034"
	running.Timeline = 3
	running.PrevTimeline = 3
	running.MaxConnections = 125
	running.MaxWorkerProcesses = 16
	running.MaxWALSenders = 12
	running.MaxPreparedXacts = 4
	running.MaxLocksPerXact = 80
	running.ChecksumVersion = 1

	for _, tc := range []struct {
		file string
		want Data
	}{{"stopped.txt", stopped}, {"running.txt", running}} {
		t.Run(tc.file, func(t *testing.T) {
			got, err := Parse(sample(t, tc.file))
			if err != nil || got != tc.want {
				t.Fatalf("Parse() = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestParseRequiresEveryField(t *testing.T) {
	lines := strings.Split(strings.TrimSpace(sample(t, "stopped.txt")), "\n")
	for i, line := range lines {
		key, _, _ := strings.Cut(line, ":")
		t.Run(key, func(t *testing.T) {
			input := strings.Join(lines[:i], "\n") + "\n" + strings.Join(lines[i+1:], "\n")
			if _, err := Parse(input); err == nil {
				t.Errorf("accepted missing %q", key)
			}
		})
	}
}

func TestParseInvalidValue(t *testing.T) {
	const checkpoint = "2/34560100"
	const walFile = "000000030000000200000034"
	input := sample(t, "running.txt")
	for _, tc := range []struct {
		name, from, to string
	}{
		{"empty state", inProduction, "  "},
		{"negative unsigned", "7000000000000000002", "-1"},
		{"system identifier overflow", "7000000000000000002", "18446744073709551616"},
		{"catalog version overflow", "202406281", "4294967296"},
		{"nondecimal", "202406281", "20x406281"},
		{"empty LSN half", checkpoint, "/34560100"},
		{"LSN high overflow", checkpoint, "100000000/34560100"},
		{"LSN low overflow", checkpoint, "2/100000000"},
		{"invalid REDO LSN", "2/34560010", "2/34Q60010"},
		{"short WAL file", walFile, "00000034"},
		{"nonhex WAL file", walFile, "00000003000000020000003Z"},
		{"mixed-case WAL file", walFile, "0000000300000002000000Ab"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.Count(input, tc.from) != 1 {
				t.Fatalf("fixture must contain %q exactly once", tc.from)
			}
			if _, err := Parse(strings.Replace(input, tc.from, tc.to, 1)); err == nil {
				t.Errorf("accepted %q", tc.to)
			}
		})
	}
}

func TestParseDuplicate(t *testing.T) {
	input := sample(t, "stopped.txt")
	for _, line := range []string{"Database cluster state: shut down", "Data page checksum version: 1"} {
		if _, err := Parse(input + line); err == nil {
			t.Errorf("accepted duplicate %q", line)
		}
	}
}

func TestParseRecoveryState(t *testing.T) {
	input := strings.Replace(sample(t, "stopped.txt"), "shut down", "shut down in recovery", 1)
	input += "Time of latest checkpoint: Mon Jan 01 00:00:00 2024\n"
	got, err := Parse(input)
	if err != nil || got.State != "shut down in recovery" {
		t.Fatalf("state = %q, err = %v", got.State, err)
	}
}
