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

package controller

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	proxycli "github.com/ydixken/pgcopydb-operator/internal/proxy/cli"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

// runProxyJobArgs runs the command line of a helper Job as its pod does, with
// an empty key directory in place of the mount. A helper reads its keys only
// after it accepted every flag and value, so the key error says that it parsed.
func runProxyJobArgs(t *testing.T, job *batchv1.Job, more ...string) (code int, stderr, keys string) {
	t.Helper()
	c := job.Spec.Template.Spec.Containers[0]
	if len(c.Command) != 1 || c.Command[0] != "/manager" || len(c.Args) == 0 || c.Args[0] != proxyName {
		t.Fatalf("%s: command %q with arguments %q is not `/manager proxy ...`", job.Name, c.Command, c.Args)
	}
	// cmd/main.go gives the arguments after "proxy" to the command line of proxy mode.
	args := append(slices.Clone(c.Args[1:]), more...)
	i := slices.Index(args, flagKeys)
	if i < 0 || i+1 >= len(args) {
		t.Fatalf("%s: no %s value in %q", job.Name, flagKeys, args)
	}
	keys = t.TempDir()
	args[i+1] = keys
	var stdout, errOut bytes.Buffer
	return proxycli.Main(args, &stdout, &errOut), errOut.String(), keys
}

// The controller and the helper share no Go name for a flag. This test gives the
// arguments of every Job to the flag parser of its subcommand.
func TestProxyJobArgumentsParse(t *testing.T) {
	plain := validProxyMigration("plain", v1beta1.ProxyRoleSender)

	full := validProxyMigration("full", v1beta1.ProxyRoleSender)
	full.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkDial, Address: testRelayAddress}
	full.Spec.Proxy.Transfer = v1beta1.ProxyTransfer{Channels: 8, ChunkSize: ptr.To(resource.MustParse("32Mi"))}
	manual := full.Spec.Proxy.Manual
	manual.Volumes.PGWAL = testProxyWAL("src-wal")
	manual.Exclude, manual.WALFiles = []string{testProxyExclude, "pgwal:*.backup"}, v1beta1.ProxyWALFilesAll
	primary, replica := manualProxyLayout(full.Spec.Proxy), manualProxyLayout(full.Spec.Proxy)
	primary.AcceptState, replica.AcceptState = proxyAcceptShutDown, proxyAcceptShutDownInRecovery

	receiver := validProxyMigration("receiver", v1beta1.ProxyRoleReceiver)
	instances := append(receiver.Spec.Proxy.Manual.Instances, v1beta1.ProxyInstance{Name: "b", Volumes: v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: "dst-b-data", Directory: "17/main"},
		PGWAL:  testProxyWAL("dst-b-wal"),
	}})
	receiver.Spec.Proxy.Manual.Instances = instances

	jobs := map[string]*batchv1.Job{
		"send, the data volume only":    buildProxyMainJob(plain, testProxyImage, manualProxyLayout(plain.Spec.Proxy)),
		"send, every optional argument": buildProxyMainJob(full, testProxyImage, manualProxyLayout(full.Spec.Proxy)),
		"send, a stopped primary":       buildProxyMainJob(full, testProxyImage, primary),
		"send, a stopped replica":       buildProxyMainJob(full, testProxyImage, replica),
		"receive":                       buildProxyMainJob(receiver, testProxyImage, manualProxyLayout(receiver.Spec.Proxy)),
		"write, the data volume only":   buildProxyWriterJob(receiver, testProxyImage, instances[0]),
		"write, with a WAL volume":      buildProxyWriterJob(receiver, testProxyImage, instances[1]),
	}
	for name, job := range jobs {
		t.Run(name, func(t *testing.T) {
			if code, stderr, keys := runProxyJobArgs(t, job); code != 1 || !strings.Contains(stderr, keys) {
				t.Errorf("arguments %q:\nexit code %d and %q, want 1 and an error about the keys in %s",
					job.Spec.Template.Spec.Containers[0].Args, code, stderr, keys)
			}
			// A flag that the helper does not have must not pass as parsed.
			if code, stderr, _ := runProxyJobArgs(t, job, "--root", "pgdata=/roots/pgdata"); code != 2 ||
				!strings.Contains(stderr, "flag provided but not defined") {
				t.Errorf("with a removed flag: exit code %d and %q, want the usage error 2", code, stderr)
			}
		})
	}
}

// The controller reads a progress line with its own struct, so the JSON names
// of the helper must be the names that the controller reads.
func TestProxyProgressLineOfTheHelper(t *testing.T) {
	sent := wire.Progress{
		Role: v1beta1.ProxyRoleSender, Step: "walk", ChunksTotal: 812, ChunksDone: 3, BytesTotal: 54198272000, BytesDone: 7,
		SystemIdentifier: "7715852956029782674", ClusterState: "shut down",
	}
	line, err := json.Marshal(sent)
	if err != nil {
		t.Fatal(err)
	}
	want := proxyProgress{
		Role: sent.Role, Step: sent.Step, ChunksTotal: 812, ChunksDone: 3, BytesTotal: 54198272000, BytesDone: 7,
		SystemIdentifier: sent.SystemIdentifier, ClusterState: sent.ClusterState,
	}
	if got, _ := scanProxyLog(string(line) + "\n"); got == nil || *got != want {
		t.Errorf("the controller read %+v from %s, want %+v", got, line, want)
	}
}
