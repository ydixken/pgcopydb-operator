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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"strconv"
)

// The two states in which no server process changes the data directory.
const (
	StateShutDown           = "shut down"
	StateShutDownInRecovery = "shut down in recovery"
)

// states is the text of pg_controldata for each value of the enum DBState in pg_control.h.
var states = [...]string{
	"starting up", StateShutDown, StateShutDownInRecovery, "shutting down",
	"in crash recovery", "in archive recovery", "in production",
}

// fileSize is PG_CONTROL_FILE_SIZE: PostgreSQL pads the file with zeros to this length.
const fileSize = 8192

// crcOffset is offsetof(ControlFileData, crc) for each pg_control version: 1300 is PostgreSQL 13 to 16,
// 1700 is 17, 1800 is 18. On a 64-bit build, every other offset that Read uses is the same in all of them.
var crcOffset = map[uint32]int{1300: 288, 1700: 288, 1800: 292}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Read decodes a global/pg_control file that PostgreSQL 13 to 18 wrote on a 64-bit little-endian machine.
// It refuses every other version, length and byte order, and a wrong CRC.
// The caller decides which states permit a copy.
func Read(r io.Reader) (Data, error) {
	b, err := io.ReadAll(io.LimitReader(r, fileSize+1))
	if err != nil {
		return Data{}, fmt.Errorf("read pg_control: %w", err)
	}
	if len(b) != fileSize {
		return Data{}, fmt.Errorf("pg_control is not %d bytes long", fileSize)
	}
	u32 := func(offset int) uint32 { return binary.LittleEndian.Uint32(b[offset:]) }
	u64 := func(offset int) uint64 { return binary.LittleEndian.Uint64(b[offset:]) }

	version := u32(8)
	// PostgreSQL finds the other byte order the same way: no real version has two zero low bytes.
	if version%65536 == 0 && version != 0 {
		return Data{}, fmt.Errorf("pg_control version %d is in big-endian byte order: only little-endian is supported",
			bits.ReverseBytes32(version))
	}
	crcAt, ok := crcOffset[version]
	if !ok {
		return Data{}, fmt.Errorf("pg_control version %d is not supported: want 1300, 1700 or 1800", version)
	}
	if crc32.Checksum(b[:crcAt], castagnoli) != u32(crcAt) {
		return Data{}, errors.New("pg_control has a wrong CRC: it is damaged, or its layout is not that of a 64-bit build")
	}
	state := u32(16)
	if state >= uint32(len(states)) {
		return Data{}, fmt.Errorf("pg_control has the unknown cluster state %d", state)
	}
	segmentSize := u32(228)
	// The limits of PostgreSQL. WALFileName divides by this value.
	if bits.OnesCount32(segmentSize) != 1 || segmentSize < 1<<20 || segmentSize > 1<<30 {
		return Data{}, fmt.Errorf("pg_control has the invalid WAL segment size %d", segmentSize)
	}

	d := Data{
		SystemIdentifier: u64(0),
		State:            states[state],
		Timeline:         u32(48),
		PrevTimeline:     u32(52),
		CheckpointLSN:    u64(32),
		RedoLSN:          u64(40),

		MinRecoveryLSN:      u64(136),
		MinRecoveryTimeline: u32(144),

		ControlVersion:       version,
		CatalogVersion:       u32(12),
		MaxAlign:             u32(204),
		BlockSize:            u32(216),
		BlocksPerSegment:     u32(220),
		WALBlockSize:         u32(224),
		WALSegmentSize:       segmentSize,
		MaxIdentifierLength:  u32(232),
		MaxIndexColumns:      u32(236),
		MaxToastChunkSize:    u32(240),
		LargeObjectChunkSize: u32(244),
		ChecksumVersion:      u32(252),
		// pg_controldata prints this constant: no supported version has the field in the file.
		DateTimeStorage:       "64-bit integers",
		Float8ArgumentPassing: "by reference",

		MaxConnections:     u32(180),
		MaxWorkerProcesses: u32(184),
		MaxWALSenders:      u32(188),
		MaxPreparedXacts:   u32(192),
		MaxLocksPerXact:    u32(196),
	}
	if b[248] != 0 {
		d.Float8ArgumentPassing = "by value"
	}
	d.RedoWALFile = WALFileName(d.Timeline, d.RedoLSN, segmentSize)
	return d, nil
}

// ReadFile reads the control file at path, which is global/pg_control in a data directory.
func ReadFile(path string) (Data, error) {
	f, err := os.Open(path)
	if err != nil {
		return Data{}, err
	}
	defer func() { _ = f.Close() }()
	return Read(f)
}

// WALFileName returns the name of the WAL segment file that holds the byte at lsn.
// For the end of a record that can be on a segment boundary, pass lsn-1.
// segmentSize must be a WAL segment size that Read accepted.
func WALFileName(timeline uint32, lsn uint64, segmentSize uint32) string {
	return fmt.Sprintf("%08X%08X%08X", timeline, lsn>>32, uint32(lsn)/segmentSize)
}

// ParseWALFileName returns the timeline and the number of a WAL segment file: its first position divided by segmentSize.
// ok is false for every other name, for example a .history or a .partial file.
// segmentSize must be a WAL segment size that Read accepted.
func ParseWALFileName(name string, segmentSize uint32) (timeline uint32, segment uint64, ok bool) {
	if !walFileName.MatchString(name) {
		return 0, 0, false
	}
	// The pattern leaves only eight hex digits for each part, so no call can fail.
	tli, _ := strconv.ParseUint(name[:8], 16, 32)
	high, _ := strconv.ParseUint(name[8:16], 16, 32)
	low, _ := strconv.ParseUint(name[16:], 16, 32)
	perHigh := uint64(1<<32) / uint64(segmentSize)
	if low >= perHigh {
		return 0, 0, false
	}
	return uint32(tli), high*perHigh + low, true
}
