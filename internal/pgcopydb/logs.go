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

package pgcopydb

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
)

// LastErrorLine returns the last structured severe error, except that a recent
// pg_restore database error survives later generic teardown summaries.
// Raw and lower-severity pg_restore errors qualify only in the recent window.
func LastErrorLine(raw []byte) string {
	var last string
	for line := range strings.Lines(string(raw)) {
		e, ok := parseLogLine(line)
		if ok && e.Message != "" && isErrorSeverity(e.Severity) && !strings.HasPrefix(e.Message, "Command was:") {
			last = e.Message
		}
	}

	var actionable string
	for _, line := range recentLogLines(raw) {
		msg := line
		e, structured := parseLogLine(line)
		if structured {
			msg = e.Message
		}
		if pgRestoreErrorLine(msg) {
			actionable = msg
			continue
		}
		if actionable != "" && structured && msg != "" && isErrorSeverity(e.Severity) &&
			!strings.HasPrefix(msg, "Command was:") && !genericFailureSummary(msg) {
			actionable = msg
		}
	}
	if actionable != "" {
		return actionable
	}
	return last
}

func pgRestoreErrorLine(line string) bool {
	const prefix = "pg_restore: error:"
	return strings.HasPrefix(line, prefix) && strings.Contains(line[len(prefix):], "ERROR:")
}

func genericFailureSummary(line string) bool {
	return supervisorDeathLine(line) ||
		strings.HasPrefix(line, "Failed to run pg_restore: exit code ") ||
		strings.HasPrefix(line, "pg_restore: warning: errors ignored on restore:") ||
		strings.HasSuffix(line, ", see above for details")
}

// logEntry is one PGCOPYDB_LOG_JSON=on line's relevant fields.
type logEntry struct {
	Severity string `json:"error_severity"`
	Message  string `json:"message"`
}

func parseLogLine(line string) (logEntry, bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "{") {
		return logEntry{}, false
	}
	var e logEntry
	if err := json.Unmarshal([]byte(line), &e); err != nil {
		return logEntry{}, false
	}
	return e, true
}

// isErrorSeverity: pgcopydb's log levels above WARN; CRITICAL/PANIC accepted
// in case the naming ever shifts toward the PostgreSQL severities.
func isErrorSeverity(s string) bool {
	switch s {
	case "ERROR", "FATAL", "CRITICAL", "PANIC":
		return true
	}
	return false
}

// permissionWindow bounds how far from the end of the tail a permission line
// may sit and still count as the attempt's terminal cause: pg_restore without
// --exit-on-error tolerates per-object permission errors and keeps going, so an
// old tolerated line must not classify an attempt that died of something else.
const permissionWindow = 40

func recentLogLines(raw []byte) []string {
	var window []string
	for line := range strings.Lines(string(raw)) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		window = append(window, line)
		if len(window) > permissionWindow {
			window = window[1:]
		}
	}
	return window
}

// PermissionDeniedLine returns a log line showing a PostgreSQL permission error
// as the attempt's terminal cause, or "". A quoted "ERROR:" alone does not
// count as severe, because that is how pg_restore relays tolerated per-object
// errors while continuing, and bare 42501 is not matched because row data could
// carry it. A miss only costs the caller its normal retry, so extend the class
// only for errors known to be deterministic and terminal.
func PermissionDeniedLine(raw []byte) string {
	return recentSevereLine(raw, func(msg string) bool {
		return strings.Contains(msg, "permission denied") || strings.Contains(msg, "SQLSTATE 42501") ||
			strings.Contains(msg, "must be owner of extension")
	})
}

// DiskFullLine returns a log line showing pgcopydb filled its work volume, or "".
// A retry cannot free that space and may die on an unrelated error. Server-side
// ENOSPC (a full target, exhausted shared memory) can clear, so it keeps retrying.
func DiskFullLine(raw []byte) string {
	return recentSevereLine(raw, func(msg string) bool {
		if serverErrorLine(msg) || strings.Contains(msg, "shared memory segment") {
			return false
		}
		return strings.Contains(msg, "No space left on device") || strings.Contains(msg, "database or disk is full")
	})
}

// serverErrorLine: pgcopydb tags PostgreSQL errors "[SOURCE pid]" or "[TARGET pid]",
// and libpq-relayed ones (pg_restore, the stream) keep the server's "ERROR:  ".
func serverErrorLine(msg string) bool {
	return strings.HasPrefix(msg, "[SOURCE ") || strings.HasPrefix(msg, "[TARGET ") ||
		strings.Contains(msg, "ERROR:  ") || strings.Contains(msg, "FATAL:  ")
}

// SchemaDriftLine returns the apply error showing the target lacks a column the
// source has (SQLSTATE 42703), or "". Only the apply sends through a pipeline, so
// the pipeline-sync context on the same target connection rules out the clone.
func SchemaDriftLine(raw []byte) string {
	var line, conn string
	for _, msg := range recentSevereMessages(raw) {
		tag, rest, ok := strings.Cut(msg, "] ")
		if !ok || !strings.HasPrefix(tag, "[TARGET ") {
			continue
		}
		switch {
		case strings.HasPrefix(rest, "[42703] "):
			line, conn = msg, tag
		case tag == conn && rest == "Context: Failed to receive pipeline sync":
			return line
		}
	}
	return ""
}

// SnapshotLostLine returns pgcopydb's refusal to resume a follow copy whose slot
// snapshot died with an earlier attempt, or "". The prefix is the runner fork's
// contract for that FATAL, which it logs before forking any copy process.
func SnapshotLostLine(raw []byte) string {
	return recentSevereLine(raw, func(msg string) bool {
		return strings.HasPrefix(msg, "Refusing to resume the copy: ")
	})
}

// HeldSnapshotLostLine returns the error of a worker that was given --snapshot
// for a snapshot the source no longer has, or "". With spec.follow.holdSnapshot
// this means the holder ended, so no later attempt can read under it either.
// PostgreSQL rejects SET TRANSACTION SNAPSHOT with "invalid snapshot identifier",
// and pgcopydb follows it with its own FATAL.
func HeldSnapshotLostLine(raw []byte) string {
	return recentSevereLine(raw, func(msg string) bool {
		return strings.HasPrefix(msg, "Failed to use given --snapshot") ||
			strings.Contains(msg, "invalid snapshot identifier")
	})
}

// snapshotIDLine is an exported snapshot identifier as PostgreSQL formats it
// (%08X-%08X-%d), which pgcopydb snapshot prints alone on stdout.
var snapshotIDLine = regexp.MustCompile(`^[0-9A-F]{8}-[0-9A-F]{8}-[0-9]+$`)

// SnapshotID returns the last snapshot identifier in a snapshot holder's log,
// or "" while the holder has not exported one yet.
func SnapshotID(raw []byte) string {
	var id string
	for line := range strings.Lines(string(raw)) {
		if s := strings.TrimSpace(line); snapshotIDLine.MatchString(s) {
			id = s
		}
	}
	return id
}

// LayoutRefusedPrefix is the prefix of the fork's refusal to receive or apply in
// a work directory that records the other follow mode (copydb_check_cdc_layout).
// The runner canary asserts the bundled pgcopydb still prints it.
const LayoutRefusedPrefix = "Refusing the work directory: "

// LayoutRefusedLine returns that refusal, or "". The recorded mode of a work
// directory does not change between attempts, and spec.follow is immutable, so
// the next attempt brings the same mode back to the same directory.
func LayoutRefusedLine(raw []byte) string {
	return recentSevereLine(raw, func(msg string) bool {
		return strings.HasPrefix(msg, LayoutRefusedPrefix)
	})
}

// recentSevereLine returns the first severe line in the terminal window that
// match accepts, or "".
func recentSevereLine(raw []byte, match func(string) bool) string {
	for _, msg := range recentSevereMessages(raw) {
		if match(msg) {
			return msg
		}
	}
	return ""
}

// recentSevereMessages returns the severe lines of the terminal window, a JSON
// line as its message.
func recentSevereMessages(raw []byte) []string {
	var severeMsgs []string
	for _, msg := range recentLogLines(raw) {
		severe := strings.Contains(msg, "ERROR:") || strings.Contains(msg, "FATAL:")
		if e, ok := parseLogLine(msg); ok {
			if e.Message == "" {
				continue
			}
			msg = e.Message
			severe = isErrorSeverity(e.Severity) || strings.Contains(msg, "FATAL:")
		}
		if severe {
			severeMsgs = append(severeMsgs, msg)
		}
	}
	return severeMsgs
}

// Clone-done markers for clone --follow, both logged by copydb_clone_database
// (cli_clone_follow.c, pgcopydb 0.18). The sentinel line is the transition the
// operator wants: base copy finished, change replay may start. The STEP 10
// post-data banner precedes it and still counts as mid-copy. Neither string
// appears elsewhere in the 0.18 source, so matching either keeps detection
// alive if upstream rewords one.
const (
	markerSentinelApply = "Updating the pgcopydb.sentinel to enable applying changes"
	markerAllStepsDone  = "All step are now done"
)

// CloneDone reports whether a worker log tail shows the clone (base copy)
// phase of a clone --follow run as finished. Plain substring matching works on
// both raw and runtime-timestamped JSON log lines; a marker truncated mid-line
// does not match, so a clipped tail degrades to "not done" and the next poll
// retries.
func CloneDone(raw []byte) bool {
	return bytes.Contains(raw, []byte(markerSentinelApply)) ||
		bytes.Contains(raw, []byte(markerAllStepsDone))
}

const markerFollowDone = "Follow mode is now done, reached endpos"

var markerAllWorkersDone = regexp.MustCompile(`Follow mode is now done, (?:[2-9]|1[0-6]) WAL workers reached endpos `)

// WorkerLogScan summarizes a timestamped log stream without retaining its body.
type WorkerLogScan struct {
	LastTimestamp     *time.Time
	CloneDone         bool
	SupervisorDeathAt *time.Time
	FollowDoneAt      *time.Time
	AllWorkersDoneAt  *time.Time
}

// ScanWorkerLogs scans timestamped pod logs and returns the markers and newest
// runtime timestamp. The reader keeps memory bounded to one log line.
func ScanWorkerLogs(raw io.Reader) (WorkerLogScan, error) {
	var scan WorkerLogScan
	if raw == nil {
		return scan, errors.New("worker log stream is nil")
	}

	reader := bufio.NewReader(raw)
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			if strings.Contains(line, markerSentinelApply) || strings.Contains(line, markerAllStepsDone) {
				scan.CloneDone = true
			}
			if stamp, _, ok := strings.Cut(line, " "); ok {
				if timestamp, parseErr := time.Parse(time.RFC3339Nano, stamp); parseErr == nil {
					if scan.LastTimestamp == nil || timestamp.After(*scan.LastTimestamp) {
						scan.LastTimestamp = &timestamp
					}
					if scan.SupervisorDeathAt == nil && supervisorDeathLine(line) {
						scan.SupervisorDeathAt = &timestamp
					}
					if scan.FollowDoneAt == nil && strings.Contains(line, markerFollowDone) {
						scan.FollowDoneAt = &timestamp
					}
					if scan.AllWorkersDoneAt == nil && markerAllWorkersDone.MatchString(line) {
						scan.AllWorkersDoneAt = &timestamp
					}
				}
			}
		}

		switch {
		case err == nil:
			continue
		case errors.Is(err, io.EOF):
			return scan, nil
		default:
			return WorkerLogScan{}, fmt.Errorf("read worker log stream: %w", err)
		}
	}
}

// Supervisor-death markers, both proven live on pgcopydb 0.18 in follow mode
// (see docs/research/upstream-issues.md): the supervisor reports the dead
// clone worker, then pid 1 logs the FATAL group termination. Plain substring
// matches keep the detection tolerant of upstream format changes around the
// message.
const (
	markerGroupTermination = "Terminating all processes in our process group"
	markerCloneProcess     = "clone process"
	markerHasTerminated    = "has terminated"
)

// supervisorDeathLine reports whether one log line carries a marker.
func supervisorDeathLine(line string) bool {
	if strings.Contains(line, markerGroupTermination) {
		return true
	}
	return strings.Contains(line, markerCloneProcess) && strings.Contains(line, markerHasTerminated)
}

// SupervisorDeath returns the runtime timestamp of the first supervisor-death
// marker in a log tail read with PodLogOptions Timestamps, so every line is
// "<RFC3339Nano> <message>". The kubelet's stamp dates the death without
// parsing pgcopydb's own log fields, whose format upstream may change. A line
// without a parsable timestamp is skipped, so a truncated tail degrades to
// "not found".
func SupervisorDeath(raw []byte) (time.Time, bool) {
	for line := range strings.Lines(string(raw)) {
		if !supervisorDeathLine(line) {
			continue
		}
		ts, _, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			continue
		}
		return t, true
	}
	return time.Time{}, false
}
