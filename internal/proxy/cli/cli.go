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

// Package cli is the command line of proxy mode: `manager proxy <subcommand>`.
// It only turns flags and files into the configuration of the role packages.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/receive"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/send"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/write"
)

const usage = "usage: manager proxy keygen|relay|send|receive|write|empty|install [flags]"

// usageError marks a command line that cannot be run as it is. It exits with 2.
type usageError struct{ error }

type command func(ctx context.Context, fs *flag.FlagSet, args []string, stdout io.Writer) error

var commands = map[string]command{
	"keygen":  runKeygen,
	"relay":   runRelay,
	"send":    runSend,
	"receive": runReceive,
	"write":   runWrite,
	"install": runInstall,
}

// Main runs `manager proxy <subcommand> [flags]` and returns the exit code.
// args starts at the subcommand.
func Main(args []string, stdout, stderr io.Writer) int {
	// A pod is stopped with SIGTERM. The roles then close their connections and files in order.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, args, stdout, stderr)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// Nothing can be done about a failed write to stderr, here and below.
	if len(args) == 0 || commands[args[0]] == nil {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("manager proxy "+args[0], flag.ContinueOnError)
	// The flag package would print an error and the whole flag list. One line is enough.
	fs.SetOutput(io.Discard)
	err := commands[args[0]](ctx, fs, args[1:], stdout)
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		fs.SetOutput(stderr)
		fs.Usage()
		return 0
	}
	_, _ = fmt.Fprintf(stderr, "%s: %v\n", fs.Name(), err)
	if _, ok := errors.AsType[usageError](err); ok {
		return 2
	}
	return 1
}

// parse reads the flags and refuses what the flag package lets pass: a stray
// argument and a required flag that is missing.
func parse(fs *flag.FlagSet, args []string, required ...string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usageError{err}
	}
	if fs.NArg() > 0 {
		return usageError{fmt.Errorf("unexpected argument %q", fs.Arg(0))}
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	for _, name := range required {
		if !set[name] {
			return usageError{fmt.Errorf("--%s is required", name)}
		}
	}
	return nil
}

// list registers a flag that may be given more than once.
func list(fs *flag.FlagSet, name, text string) *[]string {
	var values []string
	fs.Func(name, text+" (repeatable)", func(s string) error {
		values = append(values, s)
		return nil
	})
	return &values
}

// pairs registers a K=V flag that may be given more than once.
func pairs(fs *flag.FlagSet, name, text string) map[string]string {
	values := map[string]string{}
	fs.Func(name, text+" (repeatable)", func(s string) error {
		k, v, ok := strings.Cut(s, "=")
		if !ok || k == "" {
			return errors.New("want K=V")
		}
		values[k] = v
		return nil
	})
	return values
}

// volumeFlags name the volumes of one database instance and the PostgreSQL directory in each.
type volumeFlags struct {
	dataVolume, dataDirectory, walVolume, walDirectory *string
}

func registerVolumes(fs *flag.FlagSet) volumeFlags {
	return volumeFlags{
		dataVolume:    fs.String("pgdata-volume", "", "mount of the data volume"),
		dataDirectory: fs.String("pgdata-directory", "", "data directory in the data volume, relative to its mount"),
		walVolume:     fs.String("pgwal-volume", "", "mount of the WAL volume, when the WAL is not in pg_wal in the data directory"),
		walDirectory:  fs.String("pgwal-directory", "", "WAL directory in the WAL volume, relative to its mount"),
	}
}

// check refuses half a WAL pair and a directory that could leave its volume.
func (f volumeFlags) check() error {
	if (*f.walVolume == "") != (*f.walDirectory == "") {
		return usageError{errors.New("--pgwal-volume and --pgwal-directory go together")}
	}
	const notLocal = "--%s %q is not a path inside the volume"
	if !filepath.IsLocal(*f.dataDirectory) {
		return usageError{fmt.Errorf(notLocal, "pgdata-directory", *f.dataDirectory)}
	}
	if *f.walVolume != "" && !filepath.IsLocal(*f.walDirectory) {
		return usageError{fmt.Errorf(notLocal, "pgwal-directory", *f.walDirectory)}
	}
	return nil
}

// The values of --accept-state and the cluster state that each one accepts.
var acceptStates = map[string]string{
	"":                      "",
	"shut-down":             pgcontrol.StateShutDown,
	"shut-down-in-recovery": pgcontrol.StateShutDownInRecovery,
}

// peerFlags are the flags that every role with key material has.
func peerFlags(fs *flag.FlagSet) (id, keys *string) {
	return fs.String("session", "", "session id"), fs.String("keys", "", "directory written by keygen")
}

type linkFlags struct {
	mode, address *string
}

func registerLink(fs *flag.FlagSet) linkFlags {
	return linkFlags{
		mode:    fs.String("link-mode", "", "dial: connect to the relay. listen: the relay connects to this side"),
		address: fs.String("link-address", "", "the relay address to dial, or the address to bind"),
	}
}

func (f linkFlags) open(id string, role wire.Role, peer *session.Peer) (link.Link, error) {
	if *f.mode != "dial" && *f.mode != "listen" {
		return nil, usageError{fmt.Errorf("--link-mode %q is neither dial nor listen", *f.mode)}
	}
	return link.New(link.Config{Mode: *f.mode, Address: *f.address, Session: id, Role: role, Key: peer.RelayKey()})
}

// heartbeatFlag registers the interval of the heartbeats of send and receive.
func heartbeatFlag(fs *flag.FlagSet) *time.Duration {
	return fs.Duration("heartbeat-interval", wire.DefaultHeartbeat,
		"how often every connection carries a byte in each direction. Set it below the idle limit of the load balancer on the path")
}

// checkHeartbeat refuses an interval that cannot travel: the peer gets it in milliseconds.
func checkHeartbeat(interval time.Duration) error {
	if interval < time.Millisecond {
		return usageError{fmt.Errorf("--heartbeat-interval %s is below 1ms", interval)}
	}
	return nil
}

// progress prints every report as one JSON line. The operator reads the last line of the Job log.
func progress(stdout io.Writer) func(wire.Progress) {
	var mu sync.Mutex
	enc := json.NewEncoder(stdout)
	return func(p wire.Progress) {
		mu.Lock()
		defer mu.Unlock()
		// A closed stdout must not stop a copy.
		_ = enc.Encode(p)
	}
}

func runKeygen(_ context.Context, fs *flag.FlagSet, args []string, _ io.Writer) error {
	id := fs.String("session", "", "session id")
	out := fs.String("out", "", "directory that gets relay/, sender/ and receiver/")
	if err := parse(fs, args, "session", "out"); err != nil {
		return err
	}
	return session.Generate(*id, *out)
}

func runSend(ctx context.Context, fs *flag.FlagSet, args []string, stdout io.Writer) error {
	id, keys := peerFlags(fs)
	lf := registerLink(fs)
	channels := fs.Int("channels", 4, "data channels")
	chunkSize := fs.Int64("chunk-size", 64<<20, "chunk size in bytes")
	retryFor := fs.Duration("retry-for", 0, "how long a failed attempt may be followed by a new one, 0 is one attempt")
	heartbeat := heartbeatFlag(fs)
	vf := registerVolumes(fs)
	walFiles := fs.String("wal-files", "required", "required: the WAL files that a start of the copy needs. all: the whole WAL directory")
	acceptState := fs.String("accept-state", "", "shut-down or shut-down-in-recovery: the only cluster state to accept. Empty accepts both")
	exclude := list(fs, "exclude", "ROOT:GLOB, entries to leave out. ROOT is pgdata or pgwal, and GLOB is relative to its directory")
	identity := pairs(fs, "identity", "K=V, part of the identity of the copy")
	facts := pairs(fs, "fact", "K=V, a fact for the receiver")
	if err := parse(fs, args, "session", "keys", "link-mode", "link-address", "pgdata-volume", "pgdata-directory"); err != nil {
		return err
	}
	if err := errors.Join(vf.check(), checkHeartbeat(*heartbeat)); err != nil {
		return err
	}
	if *walFiles != "required" && *walFiles != "all" {
		return usageError{fmt.Errorf("--wal-files %q is neither required nor all", *walFiles)}
	}
	state, ok := acceptStates[*acceptState]
	if !ok {
		return usageError{fmt.Errorf("--accept-state %q is neither shut-down nor shut-down-in-recovery", *acceptState)}
	}
	peer, err := session.Load(*keys, "sender")
	if err != nil {
		return err
	}
	l, err := lf.open(*id, wire.RoleSender, peer)
	if err != nil {
		return err
	}
	err = send.Run(ctx, send.Config{
		Link:            l,
		Keys:            peer,
		Session:         *id,
		Channels:        *channels,
		PGDataVolume:    *vf.dataVolume,
		PGDataDirectory: *vf.dataDirectory,
		PGWALVolume:     *vf.walVolume,
		PGWALDirectory:  *vf.walDirectory,
		AllWAL:          *walFiles == "all",
		AcceptState:     state,
		ChunkSize:       *chunkSize,
		Exclude:         *exclude,
		Identity:        identity,
		Facts:           facts,
		Progress:        progress(stdout),
		RetryFor:        *retryFor,
		Heartbeat:       *heartbeat,
	})
	return errors.Join(err, l.Close())
}

func runReceive(ctx context.Context, fs *flag.FlagSet, args []string, stdout io.Writer) error {
	id, keys := peerFlags(fs)
	lf := registerLink(fs)
	retryFor := fs.Duration("retry-for", 0, "how long a failed attempt may be followed by a new one, 0 is one attempt")
	heartbeat := heartbeatFlag(fs)
	writers := list(fs, "writer", "ADDR of a writer")
	facts := pairs(fs, "fact", "K=V, a fact for the sender")
	if err := parse(fs, args, "session", "keys", "link-mode", "link-address", "writer"); err != nil {
		return err
	}
	if err := checkHeartbeat(*heartbeat); err != nil {
		return err
	}
	peer, err := session.Load(*keys, "receiver")
	if err != nil {
		return err
	}
	l, err := lf.open(*id, wire.RoleReceiver, peer)
	if err != nil {
		return err
	}
	err = receive.Run(ctx, receive.Config{
		Link:      l,
		Keys:      peer,
		Session:   *id,
		Writers:   *writers,
		Facts:     facts,
		Progress:  progress(stdout),
		RetryFor:  *retryFor,
		Heartbeat: *heartbeat,
	})
	return errors.Join(err, l.Close())
}

func runWrite(ctx context.Context, fs *flag.FlagSet, args []string, stdout io.Writer) error {
	id, keys := peerFlags(fs)
	listen := fs.String("listen", "", "address the head connects to")
	vf := registerVolumes(fs)
	if err := parse(fs, args, "session", "keys", "listen", "pgdata-volume", "pgdata-directory"); err != nil {
		return err
	}
	if err := vf.check(); err != nil {
		return err
	}
	peer, err := session.Load(*keys, "writer")
	if err != nil {
		return err
	}
	w, err := write.New(write.Config{
		Listen: *listen, Keys: peer, Session: *id,
		PGDataVolume: *vf.dataVolume, PGDataDirectory: *vf.dataDirectory,
		PGWALVolume: *vf.walVolume, PGWALDirectory: *vf.walDirectory,
		Progress: progress(stdout),
	})
	if err != nil {
		return err
	}
	return w.Run(ctx)
}

// runInstall copies this executable, so an init container can hand it to a
// container whose image does not hold it.
func runInstall(_ context.Context, fs *flag.FlagSet, args []string, _ io.Writer) error {
	to := fs.String("to", "", "path the executable is copied to")
	if err := parse(fs, args, "to"); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	src, err := os.Open(self)
	if err != nil {
		return err
	}
	dst, err := os.OpenFile(*to, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return errors.Join(err, src.Close())
	}
	_, err = io.Copy(dst, src)
	// The umask and the mode of a file that was there before must not decide whether the copy can run.
	return errors.Join(err, dst.Chmod(0o755), dst.Close(), src.Close())
}
