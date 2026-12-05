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
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

const inProduction = "in production"

// Each .control file is global/pg_control of a throwaway local cluster,
// and the .txt file next to it is what pg_controldata of that version prints for the same bytes.
// A production sample ran after an archive recovery, so its checkpoint is the first of timeline 2.
func TestReadAgreesWithPgControldata(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		version                     uint32
		state                       string
		timeline, prev, minRecovery uint32
	}{
		{"pg14-shutdown", 1300, StateShutDown, 1, 1, 0},
		{"pg14-recovery", 1300, StateShutDownInRecovery, 1, 1, 1},
		{"pg14-production", 1300, inProduction, 2, 1, 0},
		{"pg18-shutdown", 1800, StateShutDown, 1, 1, 0},
		{"pg18-recovery", 1800, StateShutDownInRecovery, 1, 1, 1},
		{"pg18-production", 1800, inProduction, 2, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := Parse(sample(t, tc.name+".txt"))
			if err != nil {
				t.Fatal(err)
			}
			got, err := ReadFile("testdata/" + tc.name + ".control")
			if err != nil || got != want {
				t.Fatalf("ReadFile() = %+v, %v\nwant %+v", got, err, want)
			}
			// The samples must keep the values that tell the three timeline fields apart.
			if got.ControlVersion != tc.version || got.State != tc.state || got.Timeline != tc.timeline ||
				got.PrevTimeline != tc.prev || got.MinRecoveryTimeline != tc.minRecovery {
				t.Errorf("sample is not what its name says: %+v", got)
			}
		})
	}
}

// controlFile17 builds a control file from the offsets of ControlFileData in pg_control.h of PostgreSQL 17.
// The repository has no real PostgreSQL 17 sample.
func controlFile17(d Data) []byte {
	b := make([]byte, 8192)
	// Padding and the fields that Read ignores are not zero in a real file.
	copy(b, bytes.Repeat([]byte{0xA5}, 296))
	le := binary.LittleEndian
	le.PutUint64(b[0:], d.SystemIdentifier)
	le.PutUint32(b[8:], d.ControlVersion)
	le.PutUint32(b[12:], d.CatalogVersion)
	le.PutUint32(b[16:], uint32(slices.Index(states[:], d.State)))
	le.PutUint64(b[32:], d.CheckpointLSN)
	le.PutUint64(b[40:], d.RedoLSN)
	le.PutUint32(b[48:], d.Timeline)
	le.PutUint32(b[52:], d.PrevTimeline)
	le.PutUint64(b[136:], d.MinRecoveryLSN)
	le.PutUint32(b[144:], d.MinRecoveryTimeline)
	le.PutUint32(b[180:], d.MaxConnections)
	le.PutUint32(b[184:], d.MaxWorkerProcesses)
	le.PutUint32(b[188:], d.MaxWALSenders)
	le.PutUint32(b[192:], d.MaxPreparedXacts)
	le.PutUint32(b[196:], d.MaxLocksPerXact)
	le.PutUint32(b[204:], d.MaxAlign)
	le.PutUint32(b[216:], d.BlockSize)
	le.PutUint32(b[220:], d.BlocksPerSegment)
	le.PutUint32(b[224:], d.WALBlockSize)
	le.PutUint32(b[228:], d.WALSegmentSize)
	le.PutUint32(b[232:], d.MaxIdentifierLength)
	le.PutUint32(b[236:], d.MaxIndexColumns)
	le.PutUint32(b[240:], d.MaxToastChunkSize)
	le.PutUint32(b[244:], d.LargeObjectChunkSize)
	b[248] = 1
	if d.Float8ArgumentPassing == "by reference" {
		b[248] = 0
	}
	le.PutUint32(b[252:], d.ChecksumVersion)
	le.PutUint32(b[288:], crc32.Checksum(b[:288], castagnoli))
	return b
}

func TestReadPostgres17Layout(t *testing.T) {
	want, err := Parse(sample(t, "running.txt"))
	if err != nil {
		t.Fatal(err)
	}
	// Not the values of a real file in this state: each field must differ from its neighbours.
	want.PrevTimeline, want.MinRecoveryLSN, want.MinRecoveryTimeline = 2, 0x2_3457_0000, 1
	want.WALBlockSize = 16384
	for _, passing := range []string{"by value", "by reference"} {
		want.Float8ArgumentPassing = passing
		got, err := Read(bytes.NewReader(controlFile17(want)))
		if err != nil || got != want {
			t.Fatalf("Read() = %+v, %v\nwant %+v", got, err, want)
		}
	}
}

func TestReadRefuses(t *testing.T) {
	valid, err := os.ReadFile("testdata/pg14-shutdown.control")
	if err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	// set changes one field and stores the CRC of the result, so that only the field can be the reason to refuse.
	set := func(offset int, value uint32) func([]byte) []byte {
		return func(b []byte) []byte {
			le.PutUint32(b[offset:], value)
			le.PutUint32(b[288:], crc32.Checksum(b[:288], castagnoli))
			return b
		}
	}
	const length, crc = "not 8192 bytes long", "wrong CRC"
	for _, tc := range []struct {
		name   string
		change func([]byte) []byte
		want   string
	}{
		{"empty", func([]byte) []byte { return nil }, length},
		{"short", func(b []byte) []byte { return b[:8191] }, length},
		{"long", func(b []byte) []byte { return append(b, 0) }, length},
		{"changed content", func(b []byte) []byte { b[40] ^= 1; return b }, crc},
		{"changed CRC", func(b []byte) []byte { b[288] ^= 1; return b }, crc},
		{"CRC at the offset of another version", set(8, 1800), crc},
		{"big endian", func(b []byte) []byte { slices.Reverse(b[8:12]); return b }, "version 1300 is in big-endian"},
		{"PostgreSQL 12", set(8, 1201), "version 1201 is not supported"},
		{"later version", set(8, 1900), "version 1900 is not supported"},
		{"unknown state", set(16, 7), "unknown cluster state 7"},
		{"negative state", set(16, 0xFFFF_FFFF), "unknown cluster state"},
		{"no segment size", set(228, 0), "invalid WAL segment size 0"},
		{"segment size is not a power of two", set(228, 3<<20), "invalid WAL segment size 3145728"},
		{"segment size below 1 MB", set(228, 1<<19), "invalid WAL segment size 524288"},
		{"segment size above 1 GB", set(228, 1<<31), "invalid WAL segment size 2147483648"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Read(bytes.NewReader(tc.change(slices.Clone(valid))))
			if err == nil || !strings.Contains(err.Error(), tc.want) || got != (Data{}) {
				t.Errorf("Read() = %+v, %v; want an error with %q", got, err, tc.want)
			}
		})
	}

	if _, err := Read(iotest.ErrReader(io.ErrClosedPipe)); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("Read() of a failing reader = %v", err)
	}
	if _, err := ReadFile("testdata/absent"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadFile() of a missing file = %v", err)
	}
}

func TestWALFileName(t *testing.T) {
	for _, tc := range []struct {
		timeline    uint32
		lsn         uint64
		segmentSize uint32
		want        string
	}{
		{1, 0, 16 << 20, "000000010000000000000000"},
		{1, 0x2_FF00_0028, 16 << 20, "0000000100000002000000FF"},
		{1, 0x2_FFFF_FFFF, 16 << 20, "0000000100000002000000FF"},
		{2, 0x3_0000_0000, 16 << 20, "000000020000000300000000"},
		{2, 0xB_00A0_0028, 1 << 20, "000000020000000B0000000A"},
		{0xABCD_EF01, 0xFFFF_FFFF_FFFF_FFFF, 1 << 20, "ABCDEF01FFFFFFFF00000FFF"},
		{1, 0x1_C000_0000, 1 << 30, "000000010000000100000003"},
	} {
		if got := WALFileName(tc.timeline, tc.lsn, tc.segmentSize); got != tc.want {
			t.Errorf("WALFileName(%d, %X, %d) = %s, want %s", tc.timeline, tc.lsn, tc.segmentSize, got, tc.want)
		}
		timeline, segment, ok := ParseWALFileName(tc.want, tc.segmentSize)
		if !ok || timeline != tc.timeline || segment != tc.lsn/uint64(tc.segmentSize) {
			t.Errorf("ParseWALFileName(%s, %d) = %d, %d, %t", tc.want, tc.segmentSize, timeline, segment, ok)
		}
	}
}

func TestParseWALFileNameRefuses(t *testing.T) {
	for _, name := range []string{
		"",
		"00000001000000020000000",
		"0000000100000002000000FFF",
		"0000000100000002000000ff",
		"0000000100000002000000FF.partial",
		"0000000100000002000000FF.00000028.backup",
		"00000002.history",
		// 4 GiB of WAL have only 256 segments of 16 MiB.
		"000000010000000200000100",
	} {
		if timeline, segment, ok := ParseWALFileName(name, 16<<20); ok {
			t.Errorf("ParseWALFileName(%q) = %d, %d", name, timeline, segment)
		}
	}
}
