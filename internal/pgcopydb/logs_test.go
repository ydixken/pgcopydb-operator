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
	"strings"
	"testing"
	"time"
)

func TestLastErrorLine(t *testing.T) {
	const (
		missingRelationError = `pg_restore: error: could not execute query: ERROR:  relation "public.events_2026_01_idx" does not exist`
		groupTermination     = "Terminating all processes in our process group"
	)
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "last actionable error wins over earlier ones",
			raw: `{"timestamp":"t","pid":1,"error_severity":"INFO","message":"STEP 1: starting"}
{"timestamp":"t","pid":1,"error_severity":"ERROR","message":"permission denied for function pg_replication_origin_drop"}
{"timestamp":"t","pid":1,"error_severity":"ERROR","message":"pgcopydb clone failed"}
{"timestamp":"t","pid":1,"error_severity":"INFO","message":"shutting down"}`,
			want: "pgcopydb clone failed",
		},
		{
			name: "fatal counts as error",
			raw:  `{"error_severity":"FATAL","message":"connection to source lost"}`,
			want: "connection to source lost",
		},
		{
			name: "raw pg_restore database error is actionable",
			raw:  missingRelationError,
			want: missingRelationError,
		},
		{
			name: "JSON wrapped pg_restore error ignores outer warning severity",
			raw: `{"error_severity":"WARNING","message":"` +
				strings.ReplaceAll(missingRelationError, `"`, `\"`) + `"}`,
			want: missingRelationError,
		},
		{
			name: "real restore chain keeps the database cause",
			raw: `{"error_severity":"WARNING","message":"pg_restore: error: could not execute query: ERROR:  relation \"public.events_2026_01_customer_id_occurred_at_idx\" does not exist"}
{"error_severity":"ERROR","message":"Command was: ALTER INDEX public.events_customer_time_idx ATTACH PARTITION public.events_2026_01_customer_id_occurred_at_idx;"}
{"error_severity":"ERROR","message":"Failed to run pg_restore: exit code 1"}
{"error_severity":"ERROR","message":"Failed to prepare schema on the target database, see above for details"}
{"error_severity":"WARNING","message":"pg_restore: warning: errors ignored on restore: 1"}
{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}
{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: `pg_restore: error: could not execute query: ERROR:  relation "public.events_2026_01_customer_id_occurred_at_idx" does not exist`,
		},
		{
			name: "last actionable database error wins",
			raw: `{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  relation \"public.first_idx\" does not exist"}
{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  relation \"public.second_idx\" does not exist"}
{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: `pg_restore: error: could not execute query: ERROR:  relation "public.second_idx" does not exist`,
		},
		{
			name: "later actionable connection error wins over earlier restore cause",
			raw: missingRelationError + "\n" +
				`{"error_severity":"ERROR","message":"connection to target database lost"}` + "\n" +
				`{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}` + "\n" +
				`{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: "connection to target database lost",
		},
		{
			name: "generic supervisor error is the fallback",
			raw: `{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}
{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: groupTermination,
		},
		{
			name: "old tolerated restore error does not override terminal fallback",
			raw: `{"error_severity":"INFO","message":"` +
				strings.ReplaceAll(missingRelationError, `"`, `\"`) + `"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow) +
				`{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}` + "\n" +
				`{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: groupTermination,
		},
		{
			name: "restore error at recent window boundary wins",
			raw: missingRelationError + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow-3) +
				`{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}` + "\n" +
				`{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want: missingRelationError,
		},
		{
			name: "invalid truncated and unrelated lines are skipped",
			raw: `DROP PUBLICATION
row value contains ERROR: but is not a subprocess failure
{"error_severity":"INFO","message":"normal data contains ERROR: text"}
{"error_severity":"ERROR","message":"Command was: SELECT secret FROM private_table;"}
{"error_severity":"ERROR","mess`,
			want: "",
		},
		{name: "no error lines", raw: `{"error_severity":"INFO","message":"done"}`, want: ""},
		{name: "empty input", raw: "", want: ""},
		{name: "unrelated plain text only", raw: "panic: not json\nERROR: still not json\n", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := LastErrorLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("LastErrorLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

// Lines of a follow in performance mode, worded as the pinned runner writes
// them (pgcopydb 0.18.159.g9d8b660: ld_stream.c:1387, sentinel.c:856,
// ld_apply.c:1268, follow.c:414, cli_clone_follow.c:1150). The raw spool keeps
// each of them, so every matcher must hold on a tail that carries no SQLite
// line, and the spool's own done lines must not read as a marker.
const (
	rawReceiveDone   = `{"error_severity":"INFO","message":"streamCloseFile: receive done at 0/4A1B2C8, signalling transform"}` + "\n"
	rawReceiveEnd    = `{"error_severity":"INFO","message":"pipeline_state_end: receive done at 0/4A1B2C8"}` + "\n"
	rawApplied       = `{"error_severity":"INFO","message":"Applied 3127 transactions in 3127 target transactions"}` + "\n"
	rawApplyEnd      = `{"error_severity":"INFO","message":"pipeline_state_end: apply done at 0/4A1B2C8"}` + "\n"
	rawSpoolTail     = rawReceiveDone + rawReceiveEnd + rawApplied + rawApplyEnd
	rawFollowDone    = `{"error_severity":"INFO","message":"Follow mode is now done, reached endpos 0/4A1B2C8 with replay_lsn 0/4A1B2C8"}` + "\n"
	rawSentinelApply = `{"error_severity":"INFO","message":"Updating the pgcopydb.sentinel to enable applying changes"}` + "\n"
)

// stamp prefixes every line with the runtime timestamp, the form the operator
// reads a worker log in.
func stamp(at time.Time, lines string) string {
	var out strings.Builder
	for line := range strings.Lines(lines) {
		out.WriteString(at.Format(time.RFC3339Nano) + " " + line)
	}
	return out.String()
}

func TestCloneDone(t *testing.T) {
	// Line shapes as the operator fetches them: the runtime's RFC3339Nano
	// stamp, a space, then pgcopydb's JSON log line. The markers are the two
	// lines pgcopydb 0.18 logs when the clone phase of clone --follow ends
	// (cli_clone_follow.c, copydb_clone_database).
	const ts = "2026-08-09T10:00:00.000000000Z "
	cloneDoneAt := time.Date(2026, 8, 9, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		raw  string
		want bool
	}{
		{
			name: "sentinel-apply marker means clone done",
			raw: ts + `{"error_severity":"INFO","message":"STEP 10: restore the post-data section to the target database"}` + "\n" +
				ts + `{"error_severity":"INFO","message":"Updating the pgcopydb.sentinel to enable applying changes"}`,
			want: true,
		},
		{
			name: "summary marker means clone done",
			raw:  ts + `{"error_severity":"INFO","message":"All step are now done, 12m34s elapsed"}`,
			want: true,
		},
		{
			name: "step banners alone are mid-copy",
			raw: ts + `{"error_severity":"INFO","message":"STEP 10: restore the post-data section to the target database"}` + "\n" +
				ts + `{"error_severity":"INFO","message":"reported write_lsn 0/5000"}`,
			want: false,
		},
		{
			name: "marker split across lines does not match",
			raw: ts + `{"error_severity":"INFO","message":"Updating the pgcopydb.sen` + "\n" +
				`tinel to enable applying changes"}`,
			want: false,
		},
		{
			// Performance mode moves the change spool out of SQLite and
			// leaves this marker where it is: it is logged by the clone
			// process, not by the stream.
			name: "a performance-mode tail carries the same marker",
			raw:  stamp(cloneDoneAt, rawSpoolTail+rawSentinelApply),
			want: true,
		},
		{
			name: "the raw spool's own done lines are not the clone marker",
			raw:  stamp(cloneDoneAt, rawSpoolTail+rawFollowDone),
			want: false,
		},
		{name: "empty tail", raw: "", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := CloneDone([]byte(tc.raw)); got != tc.want {
				t.Fatalf("CloneDone() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestScanWorkerLogs_FindsMarkerPastFormerTailLimit(t *testing.T) {
	const stamp = "2026-08-09T10:00:00.000000000Z "
	raw := strings.Repeat(stamp+`{"error_severity":"INFO","message":"reported write_lsn 0/5000"}`+"\n", 1205) +
		stamp + `{"error_severity":"INFO","message":"Updating the pgcopydb.sentinel to enable applying changes"}` + "\n"

	scan, err := ScanWorkerLogs(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if !scan.CloneDone {
		t.Fatal("scanner missed the clone marker after more than 1,000 log lines")
	}
	if scan.LastTimestamp == nil || scan.LastTimestamp.Format(time.RFC3339Nano) != "2026-08-09T10:00:00Z" {
		t.Fatalf("last timestamp = %v, want the runtime timestamp", scan.LastTimestamp)
	}
}

func TestScanWorkerLogs_PersistsFollowDoneTime(t *testing.T) {
	markerAt := time.Date(2026, 8, 9, 10, 0, 0, 0, time.UTC)
	// The raw spool's own done lines are a second older, so a match on one of
	// them would date the cutover wrongly and the row would fail.
	tail := stamp(markerAt.Add(-time.Second), rawSpoolTail)
	cases := []struct {
		name   string
		marker string
		want   bool
	}{
		{
			name:   "the abridged marker of a single stream",
			marker: `{"error_severity":"INFO","message":"Follow mode is now done, reached endpos 1/76081A70"}` + "\n",
			want:   true,
		},
		{
			// The whole line of the pinned runner, which performance mode
			// keeps word for word.
			name:   "the full marker of one worker",
			marker: rawFollowDone,
			want:   true,
		},
		{
			name:   "one word of the marker changed does not match",
			marker: strings.Replace(rawFollowDone, "is now done", "is now complete", 1),
			want:   false,
		},
		{
			name:   "the raw spool tail alone holds no marker",
			marker: "",
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scan, err := ScanWorkerLogs(strings.NewReader(tail + stamp(markerAt, tc.marker)))
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.want && (scan.FollowDoneAt == nil || !scan.FollowDoneAt.Equal(markerAt)):
				t.Fatalf("follow done time = %v, want %v", scan.FollowDoneAt, markerAt)
			case !tc.want && scan.FollowDoneAt != nil:
				t.Fatalf("follow done time = %v, want none", scan.FollowDoneAt)
			}
		})
	}
}

func TestScanWorkerLogs_DistinguishesWorkerAndSupervisor(t *testing.T) {
	first := time.Date(2026, 8, 9, 10, 0, 0, 0, time.UTC)
	raw := first.Format(time.RFC3339Nano) +
		` {"message":"Follow mode is now done, reached endpos 0/100"}` + "\n" +
		first.Add(time.Second).Format(time.RFC3339Nano) +
		` {"message":"Follow mode is now done, 2 WAL workers reached endpos 0/100, lowest replay_lsn is 0/100"}` + "\n"
	scan, err := ScanWorkerLogs(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if scan.FollowDoneAt == nil || !scan.FollowDoneAt.Equal(first) {
		t.Fatalf("worker marker = %v, want %v", scan.FollowDoneAt, first)
	}
	if scan.AllWorkersDoneAt == nil || !scan.AllWorkersDoneAt.Equal(first.Add(time.Second)) {
		t.Fatalf("supervisor marker = %v, want %v", scan.AllWorkersDoneAt, first.Add(time.Second))
	}
}

func TestScanWorkerLogs_PersistsSupervisorDeathTime(t *testing.T) {
	first := time.Date(2026, 8, 9, 10, 0, 0, 0, time.UTC)
	raw := first.Format(time.RFC3339Nano) + ` {"error_severity":"ERROR","message":"clone process 10 has terminated [6]"}` + "\n" +
		first.Add(time.Second).Format(time.RFC3339Nano) + ` {"error_severity":"INFO","message":"streamed up to write_lsn 0/5000"}` + "\n"

	scan, err := ScanWorkerLogs(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if scan.SupervisorDeathAt == nil || !scan.SupervisorDeathAt.Equal(first) {
		t.Fatalf("supervisor death time = %v, want %v", scan.SupervisorDeathAt, first)
	}
	if scan.LastTimestamp == nil || !scan.LastTimestamp.Equal(first.Add(time.Second)) {
		t.Fatalf("last timestamp = %v, want %v", scan.LastTimestamp, first.Add(time.Second))
	}
}

func TestSupervisorDeath(t *testing.T) {
	// Line shapes as PodLogOptions Timestamps returns them: the runtime's
	// RFC3339Nano stamp, a space, then pgcopydb's JSON log line. The marker
	// messages are the ones proven live on 0.18.
	stamp := time.Date(2026, 8, 9, 10, 0, 0, 0, time.UTC)
	ts := stamp.Format(time.RFC3339Nano)
	cases := []struct {
		name  string
		raw   string
		want  time.Time
		found bool
	}{
		{
			name: "group termination FATAL is the marker",
			raw: ts + ` {"timestamp":"t","pid":1,"error_severity":"FATAL","message":"Terminating all processes in our process group"}` + "\n" +
				ts + ` {"timestamp":"t","pid":42,"error_severity":"INFO","message":"streamed up to write_lsn 0/5000"}`,
			want:  stamp,
			found: true,
		},
		{
			name:  "dead clone worker report is a marker too",
			raw:   ts + ` {"timestamp":"t","pid":1,"error_severity":"ERROR","message":"clone process 10 has terminated [6]"}`,
			want:  stamp,
			found: true,
		},
		{
			name: "first marker line dates the death",
			raw: ts + ` {"error_severity":"ERROR","message":"clone process 10 has terminated [6]"}` + "\n" +
				stamp.Add(time.Second).Format(time.RFC3339Nano) + ` {"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			want:  stamp,
			found: true,
		},
		{
			name: "healthy stream has no marker",
			raw: ts + ` {"error_severity":"INFO","message":"reported write_lsn 0/5000 flush_lsn 0/5000"}` + "\n" +
				ts + ` {"error_severity":"INFO","message":"apply reached 0/5000"}`,
			found: false,
		},
		{
			name:  "marker without a parsable timestamp is skipped",
			raw:   `{"error_severity":"FATAL","message":"Terminating all processes in our process group"}`,
			found: false,
		},
		{name: "empty input", raw: "", found: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, found := SupervisorDeath([]byte(tc.raw))
			if found != tc.found {
				t.Fatalf("SupervisorDeath() found = %v, want %v", found, tc.found)
			}
			if found && !got.Equal(tc.want) {
				t.Fatalf("SupervisorDeath() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPermissionDeniedLine(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "pg_restore passthrough inside a structured line",
			raw: `{"error_severity":"INFO","message":"STEP 4: restore schema"}
{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  permission denied for schema public"}
{"error_severity":"ERROR","message":"Failed to prepare schema on the target database, see above for details"}`,
			want: "pg_restore: error: could not execute query: ERROR:  permission denied for schema public",
		},
		{
			name: "pgcopydb wrapping a libpq error keeps no ERROR prefix",
			raw:  `{"error_severity":"ERROR","message":"permission denied for function pg_replication_origin_drop"}`,
			want: "permission denied for function pg_replication_origin_drop",
		},
		{
			name: "plain psql line without JSON wrapping",
			raw:  "ERROR:  permission denied for schema public\n",
			want: "ERROR:  permission denied for schema public",
		},
		{
			name: "sqlstate form matches on an error-severity line",
			raw:  `{"error_severity":"ERROR","message":"query failed: SQLSTATE 42501"}`,
			want: "query failed: SQLSTATE 42501",
		},
		{
			name: "sqlstate on a mild line does not classify",
			raw:  `{"error_severity":"INFO","message":"note: SQLSTATE 42501 seen earlier"}`,
			want: "",
		},
		{
			name: "info severity quoting the text is not a failure",
			raw:  `{"error_severity":"INFO","message":"will fail with permission denied unless granted"}`,
			want: "",
		},
		{
			name: "bare 42501 in data is not a permission error",
			raw:  `{"error_severity":"ERROR","message":"row 42501 rejected: value out of range"}`,
			want: "",
		},
		{
			name: "first match wins",
			raw: `{"error_severity":"ERROR","message":"ERROR:  permission denied for schema audit"}
{"error_severity":"ERROR","message":"ERROR:  permission denied for schema public"}`,
			want: "ERROR:  permission denied for schema audit",
		},
		{name: "unrelated error", raw: `{"error_severity":"ERROR","message":"deadlock detected"}`, want: ""},
		{
			name: "relation ownership error does not classify",
			raw:  `{"error_severity":"ERROR","message":"must be owner of relation orders"}`,
			want: "",
		},
		{
			// pg_restore relays tolerated per-object errors this way while
			// continuing; classifying them would kill retryable attempts.
			name: "warning quoting ERROR text does not classify",
			raw:  `{"error_severity":"WARNING","message":"subprocess said: ERROR:  permission denied for schema public"}`,
			want: "",
		},
		{
			name: "warning pg_restore error remains retryable",
			raw:  `{"error_severity":"WARNING","message":"pg_restore: error: could not execute query: ERROR:  permission denied for schema public"}`,
			want: "",
		},
		{
			// libpq connect-time refusals arrive FATAL under a mild wrapper
			// severity and are deterministic.
			name: "warning quoting a FATAL libpq passthrough classifies",
			raw:  `{"error_severity":"WARNING","message":"connection attempt failed: FATAL:  permission denied for database app"}`,
			want: "connection attempt failed: FATAL:  permission denied for database app",
		},
		{
			name: "tolerated line outside the terminal window does not classify",
			raw: `{"error_severity":"ERROR","message":"ERROR:  permission denied for schema public"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow) +
				`{"error_severity":"ERROR","message":"worker was killed: out of memory"}`,
			want: "",
		},
		{
			name: "terminal permission chain classifies end to end",
			raw: strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow) +
				`{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  permission denied for schema public"}` + "\n" +
				`{"error_severity":"WARNING","message":"pg_restore: warning: errors ignored on restore: 6"}` + "\n" +
				`{"error_severity":"ERROR","message":"clone process 10 has terminated [6]"}`,
			want: "pg_restore: error: could not execute query: ERROR:  permission denied for schema public",
		},
		{name: "structured line without a message is skipped", raw: `{"error_severity":"ERROR"}` + "\npermission denied\n", want: ""},
		{name: "blank lines are skipped", raw: "\n\nERROR:  permission denied for schema public", want: "ERROR:  permission denied for schema public"},
		{name: "no input at all", raw: "", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PermissionDeniedLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("PermissionDeniedLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPermissionDeniedLineExtensionOwnership(t *testing.T) {
	// Terminal tails from the named container-reproduction captures, starting at the ownership error.
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "aadc4bf-affected-jobs1.clone.log",
			raw: `{"timestamp":"2026-09-15 15:19:43.280","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"pg_restore: error: could not execute query: ERROR:  must be owner of extension unaccent"}
{"timestamp":"2026-09-15 15:19:43.280","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"Command was: DROP EXTENSION IF EXISTS unaccent;"}
{"timestamp":"2026-09-15 15:19:43.280","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"pgcmd.c","file_line_num":1044,"message":"Failed to run pg_restore: exit code 1"}
{"timestamp":"2026-09-15 15:19:43.280","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1034,"message":"Failed to prepare schema on the target database, see above for details"}
{"timestamp":"2026-09-15 15:19:43.281","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":942,"message":"Failed to clone source database, see above for details"}
{"timestamp":"2026-09-15 15:19:43.344","pid":56,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"clone process 63 has terminated [6]"}`,
			want: "pg_restore: error: could not execute query: ERROR:  must be owner of extension unaccent",
		},
		{
			name: "aadc4bf-no-drop-affected-jobs1.clone.log",
			raw: `{"timestamp":"2026-09-15 15:20:23.332","pid":809,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"pg_restore: error: could not execute query: ERROR:  must be owner of extension citext"}
{"timestamp":"2026-09-15 15:20:23.333","pid":809,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"Command was: COMMENT ON EXTENSION citext IS 'data type for case-insensitive character strings';"}
{"timestamp":"2026-09-15 15:20:23.334","pid":809,"error_level":7,"error_severity":"ERROR","file_name":"pgcmd.c","file_line_num":1044,"message":"Failed to run pg_restore: exit code 1"}
{"timestamp":"2026-09-15 15:20:23.334","pid":809,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1034,"message":"Failed to prepare schema on the target database, see above for details"}
{"timestamp":"2026-09-15 15:20:23.334","pid":809,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":942,"message":"Failed to clone source database, see above for details"}
{"timestamp":"2026-09-15 15:20:23.380","pid":802,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"clone process 809 has terminated [6]"}`,
			want: "pg_restore: error: could not execute query: ERROR:  must be owner of extension citext",
		},
		{
			name: "e37d2bd-affected-jobs1.clone.log",
			raw: `{"timestamp":"2026-09-15 15:18:21.868","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"pg_restore: error: could not execute query: ERROR:  must be owner of extension unaccent"}
{"timestamp":"2026-09-15 15:18:21.868","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"Command was: DROP EXTENSION IF EXISTS unaccent;"}
{"timestamp":"2026-09-15 15:18:21.868","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"pgcmd.c","file_line_num":1044,"message":"Failed to run pg_restore: exit code 1"}
{"timestamp":"2026-09-15 15:18:21.868","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1034,"message":"Failed to prepare schema on the target database, see above for details"}
{"timestamp":"2026-09-15 15:18:21.868","pid":63,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":942,"message":"Failed to clone source database, see above for details"}
{"timestamp":"2026-09-15 15:18:21.929","pid":56,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"clone process 63 has terminated [6]"}`,
			want: "pg_restore: error: could not execute query: ERROR:  must be owner of extension unaccent",
		},
		{
			name: "e37d2bd-no-drop-affected-jobs1.clone.log",
			raw: `{"timestamp":"2026-09-15 15:19:00.609","pid":810,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"pg_restore: error: could not execute query: ERROR:  must be owner of extension citext"}
{"timestamp":"2026-09-15 15:19:00.609","pid":810,"error_level":7,"error_severity":"ERROR","file_name":"string_utils.c","file_line_num":500,"message":"Command was: COMMENT ON EXTENSION citext IS 'data type for case-insensitive character strings';"}
{"timestamp":"2026-09-15 15:19:00.609","pid":810,"error_level":7,"error_severity":"ERROR","file_name":"pgcmd.c","file_line_num":1044,"message":"Failed to run pg_restore: exit code 1"}
{"timestamp":"2026-09-15 15:19:00.609","pid":810,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1034,"message":"Failed to prepare schema on the target database, see above for details"}
{"timestamp":"2026-09-15 15:19:00.609","pid":810,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":942,"message":"Failed to clone source database, see above for details"}
{"timestamp":"2026-09-15 15:19:00.713","pid":803,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"clone process 810 has terminated [6]"}`,
			want: "pg_restore: error: could not execute query: ERROR:  must be owner of extension citext",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PermissionDeniedLine([]byte(tc.raw)); got != tc.want {
				t.Errorf("PermissionDeniedLine() = %q, want %q", got, tc.want)
			}
			_, following, ok := strings.Cut(tc.raw, "\n")
			if !ok || following == "" {
				t.Fatal("fixture must include the command and follow-on errors")
			}
			if got := PermissionDeniedLine([]byte(following)); got != "" {
				t.Errorf("command and follow-on errors classified as permission denied: %q", got)
			}
		})
	}
}

func TestDiskFullLine(t *testing.T) {
	const sqliteFull = "[SQLite 13: database or disk is full]: database or disk is full"
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			// Abridged from a clone --follow run whose change spool filled a
			// 200M ext4 work volume (runner v0.19.4-rc.1).
			name: "spool fills the work volume",
			raw: `{"timestamp":"2026-10-06 02:25:50.043","pid":11,"error_level":7,"error_severity":"ERROR","file_name":"catalog.c","file_line_num":11205,"message":"[SQLite 13: database or disk is full]: database or disk is full"}
{"timestamp":"2026-10-06 02:25:50.043","pid":11,"error_level":7,"error_severity":"ERROR","file_name":"catalog.c","file_line_num":11162,"message":"Failed to execute SQLite query, see above for details"}
{"timestamp":"2026-10-06 02:25:50.043","pid":11,"error_level":7,"error_severity":"ERROR","file_name":"pgsql.c","file_line_num":4643,"message":"Failed to consume from the stream at pos 0\/1FA4C10"}
{"timestamp":"2026-10-06 02:25:50.318","pid":12,"error_level":5,"error_severity":"INFO","file_name":"follow.c","file_line_num":797,"message":"Apply process has terminated"}
{"timestamp":"2026-10-06 02:25:50.401","pid":10,"error_level":7,"error_severity":"ERROR","file_name":"follow.c","file_line_num":1057,"message":"Process receive has exited with error code 12, terminating other processes"}
{"timestamp":"2026-10-06 02:25:50.512","pid":7,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"follow process 10 has terminated [12]"}`,
			want: sqliteFull,
		},
		{
			name: "a file write hits ENOSPC",
			raw:  `{"error_severity":"ERROR","message":"Failed to write file \"/work/pgcopydb/cdc/x.json\": No space left on device"}`,
			want: `Failed to write file "/work/pgcopydb/cdc/x.json": No space left on device`,
		},
		{
			name: "pg_dump cannot write its dump to the work dir",
			raw:  `{"error_severity":"ERROR","message":"pg_dump: error: could not write to output file: No space left on device"}`,
			want: "pg_dump: error: could not write to output file: No space left on device",
		},
		// A full target or exhausted shared memory can clear between
		// attempts, so those keep their retries.
		{
			name: "the target runs out of disk",
			raw:  `{"error_severity":"ERROR","message":"[TARGET 4242] [53100] ERROR:  could not extend file \"base\/16384\/16390\": No space left on device"}`,
			want: "",
		},
		{
			name: "pg_restore relays a full target",
			raw:  `{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  could not write to file \"base\/pgsql_tmp\/pgsql_tmp77.0\": No space left on device"}`,
			want: "",
		},
		// One row per serverErrorLine guard: each line carries no other marker.
		{
			name: "a source line without the server ERROR prefix",
			raw:  `{"error_severity":"ERROR","message":"[SOURCE 77] could not write to file \"pg_replslot\/pgcopydb\/xid-1234.spill\": No space left on device"}`,
			want: "",
		},
		{
			name: "a target line without the server ERROR prefix",
			raw:  `{"error_severity":"ERROR","message":"[TARGET 12] could not write to file \"base\/pgsql_tmp\/pgsql_tmp77.0\": No space left on device"}`,
			want: "",
		},
		{
			name: "pg_dump relays a server FATAL",
			raw:  `{"error_severity":"ERROR","message":"pg_dump: error: query failed: FATAL:  could not write to file \"pg_wal\/xlogtemp.123\": No space left on device"}`,
			want: "",
		},
		{
			// The server pads its severity with two spaces; one is not a relay.
			name: "a local ERROR: with one space still classifies",
			raw:  `{"error_severity":"ERROR","message":"pg_dump: ERROR: could not write to output file: No space left on device"}`,
			want: "pg_dump: ERROR: could not write to output file: No space left on device",
		},
		{
			name: "target shared memory runs out",
			raw:  `{"error_severity":"ERROR","message":"[TARGET 4242] [53100] ERROR:  could not resize shared memory segment \"\/PostgreSQL.2050732070\" to 8388608 bytes: No space left on device"}`,
			want: "",
		},
		{
			// Guards the explicit exclusion should a relay drop the server tag.
			name: "shared memory exhaustion without a server tag",
			raw:  `{"error_severity":"ERROR","message":"could not resize shared memory segment \"\/PostgreSQL.2050732070\" to 8388608 bytes: No space left on device"}`,
			want: "",
		},
		{
			name: "a mild line quoting the text does not classify",
			raw:  `{"error_severity":"INFO","message":"retrying after No space left on device"}`,
			want: "",
		},
		{
			// What a --resume attempt on the full volume logs when SQLite
			// cannot rebuild its shared-memory file: not a disk-full verdict.
			name: "resume catalog read I/O error before 0.18.36 does not classify",
			raw: `{"error_severity":"ERROR","message":"[SQLite] disk I\/O error"}
{"error_severity":"FATAL","message":"Option --resume requires option --not-consistent"}`,
			want: "",
		},
		{
			name: "resume catalog read I/O error on the bundled runner does not classify",
			raw: `{"error_severity":"ERROR","message":"[SQLite] disk I\/O error"}
{"error_severity":"FATAL","message":"Failed to check options against the previous run, see above for details"}`,
			want: "",
		},
		{
			name: "a line outside the terminal window does not classify",
			raw: `{"error_severity":"ERROR","message":"` + sqliteFull + `"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow) +
				`{"error_severity":"ERROR","message":"worker was killed: out of memory"}`,
			want: "",
		},
		{name: "no input at all", raw: "", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DiskFullLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("DiskFullLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSchemaDriftLine(t *testing.T) {
	const drift = `[TARGET 60] [42703] ERROR:  column \"extra\" of relation \"t\" does not exist`
	severe := func(msg string) string { return `{"error_severity":"ERROR","message":"` + msg + `"}` + "\n" }
	pipeline := func(conn string) string { return severe(conn + " Context: Failed to receive pipeline sync") }
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			// Abridged from an own-case probe of limitations/ddl_add_column, in
			// the PGCOPYDB_LOG_JSON=on form the worker writes.
			name: "apply replays a change naming a column the target lacks",
			raw: `{"timestamp":"2026-10-05 19:58:38.506","pid":6,"error_level":5,"error_severity":"INFO","file_name":"ld_apply.c","file_line_num":212,"message":"Applying CDC changes from replayDB \"\/work\/pgcopydb\/cdc\/00000001-00000000-01BF8B20-replay.db\" after LSN 0\/1BF8B20"}
{"timestamp":"2026-10-05 19:58:46.323","pid":6,"error_level":7,"error_severity":"ERROR","file_name":"pgsql.c","file_line_num":3313,"message":"` + drift + `"}
{"timestamp":"2026-10-05 19:58:46.323","pid":6,"error_level":7,"error_severity":"ERROR","file_name":"pgsql.c","file_line_num":3321,"message":"[TARGET 60] LINE 1: ...T INTO \"cov_ddl_add_column_o7\".\"t\" (\"id\", \"name\", \"extra\") o..."}
{"timestamp":"2026-10-05 19:58:46.323","pid":6,"error_level":7,"error_severity":"ERROR","file_name":"pgsql.c","file_line_num":3328,"message":"[TARGET 60] Context: Failed to receive pipeline sync"}
{"timestamp":"2026-10-05 19:58:46.325","pid":6,"error_level":5,"error_severity":"INFO","file_name":"sentinel.c","file_line_num":856,"message":"pipeline_state_end: apply error at 0\/1BF8B20"}
{"timestamp":"2026-10-05 19:58:46.371","pid":4,"error_level":7,"error_severity":"ERROR","file_name":"follow.c","file_line_num":1057,"message":"Process apply has exited with error code 12, terminating other processes"}
{"timestamp":"2026-10-05 19:58:46.540","pid":1,"error_level":7,"error_severity":"ERROR","file_name":"cli_clone_follow.c","file_line_num":1202,"message":"follow process 4 has terminated [12]"}`,
			want: `[TARGET 60] [42703] ERROR:  column "extra" of relation "t" does not exist`,
		},
		{
			// The direct apply of performance mode: the same pair, with no
			// replayDB line before it, and the apply's error end marker after.
			name: "the direct apply replays a change naming a column the target lacks",
			raw: severe(drift) +
				severe(`[TARGET 60] LINE 1: ...T INTO \"t\" (\"id\", \"name\", \"extra\") o...`) +
				pipeline("[TARGET 60]") +
				`{"error_severity":"INFO","message":"pipeline_state_end: apply error at 0\/4A1B2C8"}` + "\n" +
				severe("Process apply has exited with error code 12, terminating other processes"),
			want: `[TARGET 60] [42703] ERROR:  column "extra" of relation "t" does not exist`,
		},
		{
			name: "one word of the pipeline context changed does not match",
			raw: severe(drift) +
				severe("[TARGET 60] Context: Failed to receive pipeline synchronisation") +
				severe("Process apply has exited with error code 12, terminating other processes"),
			want: "",
		},
		// Only apply sends through a pipeline; every other 42703 keeps its retries.
		{
			name: "a source connection",
			raw:  severe(`[SOURCE 77] [42703] ERROR:  column \"extra\" does not exist`) + pipeline("[SOURCE 77]"),
			want: "",
		},
		{
			name: "a clone COPY into the target",
			raw: severe(`[TARGET 61] [42703] ERROR:  column \"extra\" of relation \"t\" does not exist`) +
				severe("[TARGET 61] Context: Failed to copy data to target"),
			want: "",
		},
		{
			name: "a catalog query on the target logs no SQLSTATE",
			raw:  severe(`[TARGET 61] ERROR:  column c.relispartition does not exist`) + pipeline("[TARGET 61]"),
			want: "",
		},
		{
			name: "another SQLSTATE on the apply connection",
			raw:  severe(`[TARGET 60] [42P01] ERROR:  relation \"t\" does not exist`) + pipeline("[TARGET 60]"),
			want: "",
		},
		{
			name: "the pipeline context belongs to another connection",
			raw:  severe(drift) + pipeline("[TARGET 61]"),
			want: "",
		},
		{
			name: "no pipeline context follows",
			raw:  severe(drift) + severe("follow process 4 has terminated [12]"),
			want: "",
		},
		{
			name: "mild lines do not classify",
			raw: `{"error_severity":"INFO","message":"` + drift + `"}` + "\n" +
				`{"error_severity":"INFO","message":"[TARGET 60] Context: Failed to receive pipeline sync"}`,
			want: "",
		},
		{
			name: "a line outside the terminal window does not classify",
			raw: severe(drift) + pipeline("[TARGET 60]") +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow),
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := SchemaDriftLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("SchemaDriftLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSnapshotLostLine(t *testing.T) {
	// The fork's guard at cli_clone_follow.c:712, JSON-escaped as the runner logs it.
	const refusal = `Refusing to resume the copy: 2 of 3 tables still need their data, and --not-consistent would copy them without snapshot \"0000007E-00000005-1\" of the re-used replication slot \"resume_guard\" created at 0\/18FD930`
	const want = `Refusing to resume the copy: 2 of 3 tables still need their data, and --not-consistent would copy them without snapshot "0000007E-00000005-1" of the re-used replication slot "resume_guard" created at 0/18FD930`
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			// Only the prefix is the fork's contract; the rest of the wording may change.
			name: "a follow resume refuses to copy without the slot snapshot",
			raw: `{"timestamp":"2026-10-15 20:41:03.512","pid":1,"error_level":8,"error_severity":"FATAL","file_name":"cli_clone_follow.c","file_line_num":712,"message":"` + refusal + `"}
{"timestamp":"2026-10-15 20:41:03.512","pid":1,"error_level":5,"error_severity":"INFO","file_name":"cli_clone_follow.c","file_line_num":721,"message":"Run pgcopydb stream cleanup with the same --dir, --slot-name and --origin as this run, then start over with --restart (and --drop-if-exists when the target already has the schema), or resume without --not-consistent while pgcopydb snapshot --follow keeps the snapshot alive"}`,
			want: want,
		},
		{
			name: "a mild line quoting the refusal does not classify",
			raw:  `{"error_severity":"INFO","message":"` + refusal + `"}`,
			want: "",
		},
		{
			name: "the prefix inside another message does not classify",
			raw:  `{"error_severity":"ERROR","message":"Failed to clone: ` + refusal + `"}`,
			want: "",
		},
		{
			name: "a refusal outside the terminal window does not classify",
			raw: `{"error_severity":"FATAL","message":"` + refusal + `"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow),
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := SnapshotLostLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("SnapshotLostLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

// Refusal and prefix of F18's cdc-layout-refusal, written by
// copydb_check_cdc_layout (fork:snapshot.c:825) and JSON-wrapped as the runner
// logs it. The mirror line exchanges the two modes and shares the prefix.
func TestLayoutRefusedLine(t *testing.T) {
	const refusal = `Refusing the work directory: it was started with --follow-mode performance, and this run uses --follow-mode sqlite; resume with --follow-mode performance, or run pgcopydb stream cleanup and start over with --restart`
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			// Only the prefix is the fork's contract; the rest of the wording may change.
			name: "a run in the other mode's work directory is refused",
			raw:  `{"timestamp":"2026-11-27 09:12:44.108","pid":1,"error_level":8,"error_severity":"FATAL","file_name":"snapshot.c","file_line_num":825,"message":"` + refusal + `"}`,
			want: refusal,
		},
		{
			// The fork may log the refusal at either severity, and both end the run.
			name: "the refusal classifies at ERROR too",
			raw:  `{"error_severity":"ERROR","message":"` + refusal + `"}`,
			want: refusal,
		},
		{
			name: "a mild line quoting the refusal does not classify",
			raw:  `{"error_severity":"INFO","message":"` + refusal + `"}`,
			want: "",
		},
		{
			name: "the prefix inside another message does not classify",
			raw:  `{"error_severity":"ERROR","message":"Failed to clone: ` + refusal + `"}`,
			want: "",
		},
		{
			name: "a refused resume is another cause and does not classify",
			raw:  `{"error_severity":"FATAL","message":"Refusing to resume the copy: 2 of 3 tables still need their data"}`,
			want: "",
		},
		{
			name: "a refusal outside the terminal window does not classify",
			raw: `{"error_severity":"FATAL","message":"` + refusal + `"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow),
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := LayoutRefusedLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("LayoutRefusedLine() = %q, want %q", got, tc.want)
			}
		})
	}
	if !strings.HasPrefix(refusal, LayoutRefusedPrefix) {
		t.Fatalf("the refusal of F18 does not start with LayoutRefusedPrefix %q", LayoutRefusedPrefix)
	}
	// Both refusals start with "Refusing", and the chain in handleFailedJob gives
	// the first match the verdict, so neither classifier may take the other's line.
	if got := SnapshotLostLine([]byte(`{"error_severity":"FATAL","message":"` + refusal + `"}`)); got != "" {
		t.Errorf("SnapshotLostLine() = %q, want the layout refusal left to LayoutRefusedLine", got)
	}
}

// The origin error stays retryable: the retry gate holds on the orphaned apply backend that
// keeps the origin busy, and a classifier hit here would fail the Migration instead.
func TestOriginBusyIsNotTerminal(t *testing.T) {
	const busy = "replication origin with ID 1 is already active for PID 4242"
	raw := []byte(`{"error_severity":"ERROR","message":"[TARGET 4321] ERROR:  ` + busy + `"}` + "\n")
	if got := LastErrorLine(raw); !strings.Contains(got, busy) {
		t.Fatalf("LastErrorLine() = %q, want the origin error read as the attempt's last error", got)
	}
	for name, classify := range terminalReaders {
		if got := classify(raw); got != "" {
			t.Errorf("%s() = %q, want the origin error left retryable", name, got)
		}
	}
}

func TestSnapshotID(t *testing.T) {
	const created = `{"error_severity":"INFO","message":"Created logical replication slot \"s\" with plugin \"pgoutput\" at 16536/CEA2D370 and exported snapshot 000005E3-00000007-1"}`
	cases := []struct {
		name, raw, want string
	}{
		{"the printed identifier counts", created + "\n000005E3-00000007-1\n", "000005E3-00000007-1"},
		{"the identifier inside a log message does not count", created + "\n", ""},
		{"nothing before the export", "", ""},
		{"lower case is not PostgreSQL's format", "000005e3-00000007-1\n", ""},
		{"the last identifier wins", "00000001-00000002-1\n000005E3-00000007-1\n", "000005E3-00000007-1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := SnapshotID([]byte(c.raw)); got != c.want {
				t.Fatalf("SnapshotID = %q, want %q", got, c.want)
			}
		})
	}
}

func TestHeldSnapshotLostLine(t *testing.T) {
	// JSON-escaped as the runner logs them.
	const fatal = `Failed to use given --snapshot \"000005E3-00000007-1\"`
	const server = `[SOURCE 4242] ERROR:  invalid snapshot identifier: \"000005E3-00000007-1\"`
	cases := []struct {
		name, raw, want string
	}{
		{"pgcopydb's FATAL classifies", `{"error_severity":"FATAL","message":"` + fatal + `"}`,
			`Failed to use given --snapshot "000005E3-00000007-1"`},
		{"the server error classifies", `{"error_severity":"ERROR","message":"` + server + `"}`,
			`[SOURCE 4242] ERROR:  invalid snapshot identifier: "000005E3-00000007-1"`},
		{"a mild line does not classify", `{"error_severity":"INFO","message":"` + fatal + `"}`, ""},
		{"an unrelated error does not classify", `{"error_severity":"ERROR","message":"connection refused"}`, ""},
		{"the FATAL before the terminal window does not classify",
			`{"error_severity":"FATAL","message":"` + fatal + `"}` + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow), ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := HeldSnapshotLostLine([]byte(c.raw)); got != c.want {
				t.Fatalf("HeldSnapshotLostLine = %q, want %q", got, c.want)
			}
		})
	}
}

// The fork's summary of the foreign keys it did not create normally, in the
// shapes the two readers deliver: JobLogs passes the runner's JSON line
// through, JobLogStream prefixes the kubelet's timestamp.
const (
	fkReport  = "/work/pgcopydb/schema/fkeys-violated.json"
	fkSummary = `Foreign keys violated by rows of the target: 2 created NOT VALID, 1 not created, see "` +
		fkReport + `"; fix those rows, then run ALTER TABLE ... VALIDATE CONSTRAINT`
	fkSummaryJSON = `{"timestamp":"2026-12-01 09:12:44.108","pid":1,"error_level":4,"error_severity":"WARN",` +
		`"file_name":"dump_restore.c","file_line_num":1338,"message":"Foreign keys violated by rows of the target: ` +
		`2 created NOT VALID, 1 not created, see \"` + fkReport + `\"; fix those rows, then run ALTER TABLE ... VALIDATE CONSTRAINT"}`
	fkStamp = "2026-12-01T09:12:44.108000000Z "
	// fkuPlainLine is verbatim from a PG16 fork run, including the two spaces
	// the runner leaves after the source file. Nothing may anchor the pattern.
	fkuPlainLine = `2026-12-04 19:18:57.219 9 WARN dump_restore.c:1433  Foreign keys created without validation: ` +
		`2 created NOT VALID, 1 validated because PostgreSQL refuses NOT VALID, ` +
		`see "/tmp/fk-skip/schema/fkeys-unvalidated.json"`
)

func TestViolatedForeignKeys(t *testing.T) {
	cases := []struct {
		name   string
		raw    string
		want   ForeignKeysViolated
		wantOK bool
	}{
		{
			name: "a log without the summary reports nothing",
			raw:  `{"error_severity":"INFO","message":"STEP 8: restore the post-data section to the target database"}`,
		},
		{
			name:   "the plaintext summary",
			raw:    fkSummary,
			want:   ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport},
			wantOK: true,
		},
		{
			// The parser stays honest; the controller decides what zeros mean.
			name:   "a summary counting nothing still parses",
			raw:    `Foreign keys violated by rows of the target: 0 created NOT VALID, 0 not created, see "` + fkReport + `"; fix those rows`,
			want:   ForeignKeysViolated{Report: fkReport},
			wantOK: true,
		},
		{
			name:   "the JSON line unnests, and the path keeps no backslash",
			raw:    fkSummaryJSON,
			want:   ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport},
			wantOK: true,
		},
		{
			name:   "the stream's timestamp in front of the JSON line",
			raw:    fkStamp + fkSummaryJSON,
			want:   ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport},
			wantOK: true,
		},
		{
			name:   "the stream's timestamp in front of a plaintext line",
			raw:    fkStamp + fkSummary,
			want:   ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport},
			wantOK: true,
		},
		{
			name: "a line clipped before the anchor reports nothing",
			raw:  `Foreign keys violated by rows of the target: 2 created NOT VALID, 1 not created, see "/work/pgcopydb/sch`,
		},
		{
			// Running the pattern against the envelope would yield a path
			// ending in a backslash, so a broken envelope must report nothing.
			name: "a JSON line that does not unmarshal reports nothing",
			raw:  `{"error_severity":"WARN","message":"` + fkSummary + `"`,
		},
		{
			name:   "a report path that contains a quote reads whole",
			raw:    `Foreign keys violated by rows of the target: 1 created NOT VALID, 0 not created, see "/work/pg"copydb/f.json"; fix those rows`,
			want:   ForeignKeysViolated{NotValid: 1, Report: `/work/pg"copydb/f.json`},
			wantOK: true,
		},
		{
			name: "two runs in one tail: the newer one describes the target",
			raw: `Foreign keys violated by rows of the target: 9 created NOT VALID, 9 not created, see "/old.json"; fix those rows` +
				"\n" + fkSummary + "\n",
			want:   ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport},
			wantOK: true,
		},
		{
			name: "a count that does not fit the field reports nothing",
			raw:  `Foreign keys violated by rows of the target: 12345678901234567890 created NOT VALID, 1 not created, see "` + fkReport + `"; fix those rows`,
		},
		{
			name: "a second count that does not fit the field reports nothing",
			raw:  `Foreign keys violated by rows of the target: 1 created NOT VALID, 12345678901234567890 not created, see "` + fkReport + `"; fix those rows`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ViolatedForeignKeys([]byte(tc.raw))
			if ok != tc.wantOK {
				t.Fatalf("ViolatedForeignKeys() ok = %v, want %v (got %+v)", ok, tc.wantOK, got)
			}
			if got != tc.want {
				t.Fatalf("ViolatedForeignKeys() = %+v, want %+v", got, tc.want)
			}
			if strings.Contains(got.Report, `\`) {
				t.Fatalf("the report path carries a backslash: %q", got.Report)
			}
		})
	}
}

// TestViolatedForeignKeysIsNotAnError pins that no existing classifier sees
// the summary: it is logged at WARN, and every classifier wants a severe line.
func TestViolatedForeignKeysIsNotAnError(t *testing.T) {
	assertNoTerminalCause(t, []byte(fkSummaryJSON+"\n"))
}

// terminalReaders are the classifiers that spend no retry and fail the
// Migration instead, so a tolerated line must reach none of them.
var terminalReaders = map[string]func([]byte) string{
	"PermissionDeniedLine":     PermissionDeniedLine,
	"DiskFullLine":             DiskFullLine,
	"SchemaDriftLine":          SchemaDriftLine,
	"SnapshotLostLine":         SnapshotLostLine,
	"LayoutRefusedLine":        LayoutRefusedLine,
	"ForeignKeyNotCreatedLine": ForeignKeyNotCreatedLine,
}

// assertNoTerminalCause also covers LastErrorLine, which is not terminal on
// its own but names the cause every failure message carries.
func assertNoTerminalCause(t *testing.T, raw []byte) {
	t.Helper()
	if got := LastErrorLine(raw); got != "" {
		t.Errorf("LastErrorLine = %q, want no match", got)
	}
	for name, classify := range terminalReaders {
		if got := classify(raw); got != "" {
			t.Errorf("%s = %q, want no match", name, got)
		}
	}
}

// pg_restore's stderr for one violated foreign key, as the runner logs it:
// three entries, the first two at ERROR although the run goes on.
const fkRestoreBlock = `{"error_severity":"ERROR","message":"pg_restore: error: could not execute query: ERROR:  insert or update on table \"child\" violates foreign key constraint \"child_parent_fk\""}` + "\n" +
	`{"error_severity":"ERROR","message":"DETAIL:  Key (parent_id)=(123) is not present in table \"parent\"."}` + "\n" +
	`{"error_severity":"ERROR","message":"Command was: ALTER TABLE ONLY public.child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id);"}` + "\n" +
	`{"error_severity":"WARN","message":"pg_restore: warning: errors ignored on restore: 1"}` + "\n" +
	`{"error_severity":"ERROR","message":"Failed to run pg_restore: exit code 1"}` + "\n"

// TestLastErrorLine_ToleratedForeignKeys: a tolerated block must not name the
// cause of a death that happens after it.
func TestLastErrorLine_ToleratedForeignKeys(t *testing.T) {
	const death = `[TARGET 4242] ERROR:  relation "public.child" does not exist`
	raw := []byte(fkRestoreBlock + fkSummaryJSON + "\n" +
		`{"error_severity":"FATAL","message":"[TARGET 4242] ERROR:  relation \"public.child\" does not exist"}` + "\n")
	if got := LastErrorLine(raw); got != death {
		t.Fatalf("LastErrorLine() = %q, want the unrelated cause %q", got, death)
	}

	// The same block alone: whatever it reports, it is not the foreign key.
	got := LastErrorLine([]byte(fkRestoreBlock + fkSummaryJSON + "\n"))
	if strings.Contains(got, "foreign key constraint") || strings.Contains(got, "is not present in table") {
		t.Fatalf("LastErrorLine() = %q, want no tolerated foreign-key line", got)
	}
}

// TestLastErrorLine_StrictForeignKeyFailure is the counter-test: with
// failOnForeignKeyViolation the run dies of the violation, no summary is
// logged, and the cause must still name the constraint.
func TestLastErrorLine_StrictForeignKeyFailure(t *testing.T) {
	got := LastErrorLine([]byte(fkRestoreBlock))
	if !strings.Contains(got, `violates foreign key constraint \"child_parent_fk\"`) &&
		!strings.Contains(got, `violates foreign key constraint "child_parent_fk"`) {
		t.Fatalf("LastErrorLine() = %q, want the constraint named", got)
	}
}

// TestScanWorkerLogs_FindsForeignKeySummary: the follow path sees the summary
// in the stream, so the exit-0 pass does not have to read the log again.
func TestScanWorkerLogs_FindsForeignKeySummary(t *testing.T) {
	raw := fkStamp + `{"error_severity":"INFO","message":"reported write_lsn 0/5000"}` + "\n" +
		fkStamp + fkSummaryJSON + "\n"

	scan, err := ScanWorkerLogs(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if scan.ForeignKeys == nil {
		t.Fatal("the scan missed the foreign-key summary")
	}
	want := ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport}
	if *scan.ForeignKeys != want {
		t.Fatalf("scan.ForeignKeys = %+v, want %+v", *scan.ForeignKeys, want)
	}

	scan, err = ScanWorkerLogs(strings.NewReader(rawSpoolTail))
	if err != nil {
		t.Fatal(err)
	}
	if scan.ForeignKeys != nil {
		t.Fatalf("scan.ForeignKeys = %+v, want none", *scan.ForeignKeys)
	}
}

// fkNotCreated is the fork's report of one foreign key it left off the target,
// with the pg_restore list name as it prints it: schema, table, constraint and
// owner, space separated and unquoted. fkNotCreatedLog is the runner's JSON
// line for it, whose envelope escapes the quotes around the report path.
const (
	fkNotCreated = ForeignKeyNotCreatedPrefix +
		`fkv pt pt_parent_fk postgres, see "` + fkReport + `"`
	fkNotCreatedLog = `{"error_severity":"ERROR","message":"` + ForeignKeyNotCreatedPrefix +
		`fkv pt pt_parent_fk postgres, see \"` + fkReport + `\""}`
)

func TestForeignKeyNotCreatedLine(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			// Only the prefix is the fork's contract; the rest may be reworded.
			name: "the report classifies at ERROR",
			raw:  fkNotCreatedLog,
			want: fkNotCreated,
		},
		{
			name: "a mild line quoting the report does not classify",
			raw:  strings.Replace(fkNotCreatedLog, `"ERROR"`, `"INFO"`, 1),
			want: "",
		},
		{
			name: "the prefix behind other text does not classify",
			raw:  strings.Replace(fkNotCreatedLog, `"message":"`, `"message":"Failed to restore: `, 1),
			want: "",
		},
		{
			name: "the tolerated summary alone does not classify",
			raw:  fkSummaryJSON,
			want: "",
		},
		{
			name: "a report outside the terminal window does not classify",
			raw: fkNotCreatedLog + "\n" +
				strings.Repeat(`{"error_severity":"INFO","message":"COPY progress"}`+"\n", permissionWindow),
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ForeignKeyNotCreatedLine([]byte(tc.raw)); got != tc.want {
				t.Fatalf("ForeignKeyNotCreatedLine() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestForeignKeyNotCreatedSurvivesTheToleratedGuard: the strict report and the
// tolerated summary arrive in the same tail, and the guard that silences the
// pg_restore triple must leave the report as the attempt's cause.
func TestForeignKeyNotCreatedSurvivesTheToleratedGuard(t *testing.T) {
	raw := []byte(fkRestoreBlock + fkNotCreatedLog + "\n" + fkSummaryJSON + "\n")
	if got := ForeignKeyNotCreatedLine(raw); got != fkNotCreated {
		t.Fatalf("ForeignKeyNotCreatedLine() = %q, want the report", got)
	}
	if got := LastErrorLine(raw); got != fkNotCreated {
		t.Fatalf("LastErrorLine() = %q, want the report", got)
	}
}

// The fork's summary under --skip-fk-validation, in the shapes the readers
// deliver: the runner's JSON line, and its plain line as the fork prints it.
const (
	fkuReport  = "/work/pgcopydb/schema/fkeys-unvalidated.json"
	fkuSummary = `Foreign keys created without validation: 7 created NOT VALID, 2 validated because PostgreSQL refuses NOT VALID, see "` +
		fkuReport + `"`
	fkuSummaryJSON = `{"timestamp":"2026-12-01 09:12:44.108","pid":1,"error_level":4,"error_severity":"WARN",` +
		`"file_name":"dump_restore.c","file_line_num":1352,"message":"Foreign keys created without validation: ` +
		`7 created NOT VALID, 2 validated because PostgreSQL refuses NOT VALID, see \"` + fkuReport + `\""}`
)

func TestUnvalidatedForeignKeys(t *testing.T) {
	cases := []struct {
		name   string
		raw    string
		want   ForeignKeysUnvalidated
		wantOK bool
	}{
		{
			name: "a log without the summary reports nothing",
			raw:  `{"error_severity":"INFO","message":"STEP 8: restore the post-data section to the target database"}`,
		},
		{
			name:   "the plaintext summary",
			raw:    fkuSummary,
			want:   ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport},
			wantOK: true,
		},
		{
			// The real runner line of a PG16 fork run, prefix and all.
			name:   "the fork's own plain line, with its log prefix",
			raw:    fkuPlainLine,
			want:   ForeignKeysUnvalidated{NotValid: 2, Validated: 1, Report: "/tmp/fk-skip/schema/fkeys-unvalidated.json"},
			wantOK: true,
		},
		{
			// The parser stays honest; the controller decides what zeros mean.
			name:   "a summary counting nothing still parses",
			raw:    `Foreign keys created without validation: 0 created NOT VALID, 0 validated because PostgreSQL refuses NOT VALID, see "` + fkuReport + `"`,
			want:   ForeignKeysUnvalidated{Report: fkuReport},
			wantOK: true,
		},
		{
			name:   "the JSON line unnests, and the path keeps no backslash",
			raw:    fkuSummaryJSON,
			want:   ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport},
			wantOK: true,
		},
		{
			name:   "the stream's timestamp in front of the JSON line",
			raw:    fkStamp + fkuSummaryJSON,
			want:   ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport},
			wantOK: true,
		},
		{
			name:   "the stream's timestamp in front of a plaintext line",
			raw:    fkStamp + fkuSummary,
			want:   ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport},
			wantOK: true,
		},
		{
			name: "a line clipped before the anchor reports nothing",
			raw:  `Foreign keys created without validation: 7 created NOT VALID, 2 validated because PostgreSQL refuses NOT VALID, see "/work/pgcopydb/sch`,
		},
		{
			name: "a JSON line that does not unmarshal reports nothing",
			raw:  `{"error_severity":"WARN","message":"` + fkuSummary + `"`,
		},
		{
			name: "a summary whose wording drifted reports nothing",
			raw:  `Foreign keys created without validation: 7 NOT VALID, 2 validated, see "` + fkuReport + `"`,
		},
		{
			name:   "a report path that contains a quote reads whole",
			raw:    `Foreign keys created without validation: 1 created NOT VALID, 0 validated because PostgreSQL refuses NOT VALID, see "/work/pg"copydb/f.json"`,
			want:   ForeignKeysUnvalidated{NotValid: 1, Report: `/work/pg"copydb/f.json`},
			wantOK: true,
		},
		{
			name: "two runs in one tail: the newer one describes the target",
			raw: `Foreign keys created without validation: 9 created NOT VALID, 9 validated because PostgreSQL refuses NOT VALID, see "/old.json"` +
				"\n" + fkuSummary + "\n",
			want:   ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport},
			wantOK: true,
		},
		{
			name: "a count that does not fit the field reports nothing",
			raw:  `Foreign keys created without validation: 12345678901234567890 created NOT VALID, 2 validated because PostgreSQL refuses NOT VALID, see "` + fkuReport + `"`,
		},
		{
			name: "a second count that does not fit the field reports nothing",
			raw:  `Foreign keys created without validation: 7 created NOT VALID, 12345678901234567890 validated because PostgreSQL refuses NOT VALID, see "` + fkuReport + `"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := UnvalidatedForeignKeys([]byte(tc.raw))
			if ok != tc.wantOK {
				t.Fatalf("UnvalidatedForeignKeys() ok = %v, want %v (got %+v)", ok, tc.wantOK, got)
			}
			if got != tc.want {
				t.Fatalf("UnvalidatedForeignKeys() = %+v, want %+v", got, tc.want)
			}
			if strings.Contains(got.Report, `\`) {
				t.Fatalf("the report path carries a backslash: %q", got.Report)
			}
		})
	}
}

// TestForeignKeySummariesDoNotCrossRead: the two summaries are different
// states of the target, so neither reader may answer for the other's line.
func TestForeignKeySummariesDoNotCrossRead(t *testing.T) {
	if fk, ok := ViolatedForeignKeys([]byte(fkuSummary)); ok {
		t.Errorf("ViolatedForeignKeys read the skip summary as %+v", fk)
	}
	if fk, ok := UnvalidatedForeignKeys([]byte(fkSummary)); ok {
		t.Errorf("UnvalidatedForeignKeys read the violation summary as %+v", fk)
	}
}

// TestScanWorkerLogs_FindsSkipSummary: the follow path sees the skip summary
// in the timestamped stream, and a stream without it reports none.
func TestScanWorkerLogs_FindsSkipSummary(t *testing.T) {
	scan, err := ScanWorkerLogs(strings.NewReader(fkStamp + fkuSummaryJSON + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if scan.UnvalidatedKeys == nil {
		t.Fatal("scan.UnvalidatedKeys is nil, want the summary")
	}
	want := ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport}
	if *scan.UnvalidatedKeys != want {
		t.Fatalf("scan.UnvalidatedKeys = %+v, want %+v", *scan.UnvalidatedKeys, want)
	}
	if scan.ForeignKeys != nil {
		t.Fatalf("scan.ForeignKeys = %+v, want none", *scan.ForeignKeys)
	}
	scan, err = ScanWorkerLogs(strings.NewReader(fkStamp + fkSummaryJSON + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if scan.UnvalidatedKeys != nil {
		t.Fatalf("scan.UnvalidatedKeys = %+v, want none", *scan.UnvalidatedKeys)
	}
}

// TestSkipSummaryIsNotAnError: the skip is requested behaviour, so no
// classifier may spend the retry budget or fail the Migration over it. The
// unstamped form is what JobLogs hands the classifiers.
func TestSkipSummaryIsNotAnError(t *testing.T) {
	assertNoTerminalCause(t, []byte(fkuSummaryJSON+"\n"))
}

// TestBothForeignKeySummariesInOneTail: in skip mode a partitioned table
// before PostgreSQL 18 whose rows really violate the key ends the run at 122
// and lands in the violation report, so one log can carry both summaries.
// Each reader must find its own and ignore the other.
func TestBothForeignKeySummariesInOneTail(t *testing.T) {
	raw := []byte(fkuSummaryJSON + "\n" + fkSummaryJSON + "\n" + fkNotCreatedLog)
	violated, ok := ViolatedForeignKeys(raw)
	if !ok || violated != (ForeignKeysViolated{NotValid: 2, NotCreated: 1, Report: fkReport}) {
		t.Fatalf("ViolatedForeignKeys() = %+v, ok = %v", violated, ok)
	}
	unvalidated, ok := UnvalidatedForeignKeys(raw)
	if !ok || unvalidated != (ForeignKeysUnvalidated{NotValid: 7, Validated: 2, Report: fkuReport}) {
		t.Fatalf("UnvalidatedForeignKeys() = %+v, ok = %v", unvalidated, ok)
	}
	// The run still died of the key it could not create, and that line is what
	// names the cause.
	if got := ForeignKeyNotCreatedLine(raw); got == "" {
		t.Fatal("ForeignKeyNotCreatedLine() found nothing, want the report")
	}
}
