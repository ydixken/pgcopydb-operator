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

package platform

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const (
	crunchyReplicaTestPrimary = "db-a-0"
	crunchyReplicaTestFlush   = "0/12000000"
	crunchyReplicaTestKind    = "PostgresCluster"
	crunchyReplicaTestSet     = "StatefulSet"
	crunchyReplicaTestB       = "db-b"
	crunchyReplicaTestC       = "db-c"
	crunchyReplicaTestOther   = "move-02"      // the session of somebody else
	crunchyReplicaTestApp     = "dbname='app'" // the database app as psql gets it
)

// crunchyReplicaReplaySQL is the statement that compares the replay of a replica with a flush position.
func crunchyReplicaReplaySQL(flush string) string {
	return "select pg_last_wal_replay_lsn() >= '" + flush + "'::pg_lsn, pg_last_wal_replay_lsn()"
}

type crunchyReplicaPatch struct{ kind, name, body string }

// crunchyReplicaWrites records each patch that the connector sends, and fails the test on any other write.
type crunchyReplicaWrites struct {
	client.Client
	t       *testing.T
	patches []crunchyReplicaPatch
}

func (w *crunchyReplicaWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	body, err := patch.Data(obj)
	if err != nil {
		return err
	}
	kind := obj.GetObjectKind().GroupVersionKind().Kind
	if _, ok := obj.(*appsv1.StatefulSet); ok {
		kind = crunchyReplicaTestSet
	}
	w.patches = append(w.patches, crunchyReplicaPatch{kind, obj.GetName(), string(body)})
	return w.Client.Patch(ctx, obj, patch, opts...)
}

func (w *crunchyReplicaWrites) forbidden(verb string, obj client.Object) error {
	w.t.Errorf("the connector sent a %s of %T %s: it only patches", verb, obj, obj.GetName())
	return errors.New("forbidden write")
}

func (w *crunchyReplicaWrites) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	return w.forbidden("create", obj)
}

func (w *crunchyReplicaWrites) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	return w.forbidden("update", obj)
}

func (w *crunchyReplicaWrites) Delete(_ context.Context, obj client.Object, _ ...client.DeleteOption) error {
	return w.forbidden("delete", obj)
}

// crunchyReplicaStartPatches returns the patches that could start a database: a patch
// that names spec.shutdown, and a StatefulSet patch with a replicas value other than 0.
func crunchyReplicaStartPatches(patches []crunchyReplicaPatch) []string {
	var bad []string
	for _, p := range patches {
		compact := strings.ReplaceAll(p.body, " ", "")
		scales := p.kind == crunchyReplicaTestSet && strings.Contains(compact, `"replicas":`) && !strings.Contains(compact, `"replicas":0`)
		if strings.Contains(compact, `"shutdown"`) || scales {
			bad = append(bad, p.kind+" "+p.name+": "+p.body)
		}
	}
	return bad
}

// crunchyReplicaFixture is a PostgresCluster "db" with the primary db-a and the
// streaming replicas db-b and db-c. The test plays Crunchy PGO, the StatefulSet controller and PostgreSQL.
type crunchyReplicaFixture struct {
	t      *testing.T
	c      *crunchyReplica
	exec   *platformtest.Exec
	writes *crunchyReplicaWrites
	// answers gives the output of psql by pod, then by "<database>: <statement>" or by the statement alone.
	answers map[string]map[string]string
}

func newCrunchyReplicaFixture(t *testing.T) *crunchyReplicaFixture {
	t.Helper()
	d, exec := testDeps(t, "db")
	writes := &crunchyReplicaWrites{Client: k8sClient, t: t}
	d.Client = writes
	f := &crunchyReplicaFixture{t: t, c: &crunchyReplica{d}, exec: exec, writes: writes, answers: map[string]map[string]string{}}
	owner := platformtest.CrunchyCluster(d.Cluster.Namespace, "db")
	apply(t, withIdentifier(owner, testIdentifier))
	for _, instance := range []string{testInstance, crunchyReplicaTestB, crunchyReplicaTestC} {
		f.addInstance(owner, instance)
		f.answers[instance+"-0"] = map[string]string{
			crunchyReplicaSQLRecovery: "t", crunchyReplicaSQLReceiver: "streaming",
			crunchyReplicaReplaySQL(crunchyReplicaTestFlush): "t|" + crunchyReplicaTestFlush,
		}
	}
	f.answers[crunchyReplicaTestPrimary] = map[string]string{
		crunchyReplicaSQLRecovery:      "f",
		crunchyReplicaSQLDatabases:     "app\npostgres\ntemplate1",
		crunchyReplicaSQLUnlogged:      "",
		crunchyReplicaSQLSubscriptions: "",
		crunchyReplicaSQLXmax:          "750",
	}
	f.capture(crunchyReplicaTestFlush, 750, 750, 1000)
	exec.Answer = func(pod, _ string, argv []string) ([]byte, error) {
		if len(argv) != 9 || argv[0] != "psql" {
			return nil, fmt.Errorf("%v is not the psql call of Deps.sql", argv)
		}
		database, statement := strings.TrimSuffix(strings.TrimPrefix(argv[6], "dbname='"), "'"), argv[8]
		if out, ok := f.answers[pod][database+": "+statement]; ok {
			return []byte(out + "\n"), nil
		}
		if out, ok := f.answers[pod][statement]; ok {
			return []byte(out + "\n"), nil
		}
		return nil, fmt.Errorf("pod %s has no answer for %q in database %s", pod, statement, database)
	}
	// The never-start rule holds for every patch of every test of this file.
	t.Cleanup(func() {
		if bad := crunchyReplicaStartPatches(writes.patches); len(bad) > 0 {
			t.Errorf("the connector sent patches that can start a database: %q", bad)
		}
	})
	return f
}

// addInstance creates the StatefulSet, the claims and the ready pod of one instance.
func (f *crunchyReplicaFixture) addInstance(owner client.Object, instance string) {
	f.t.Helper()
	apply(f.t, platformtest.InstanceSet(owner, "db", instance), platformtest.DatabasePod(owner.GetNamespace(), "db", instance))
	for _, claim := range platformtest.Claims(owner, "db", instance) {
		apply(f.t, claim)
	}
}

// capture sets what the primary answers to the capture statement.
func (f *crunchyReplicaFixture) capture(flush string, xmin, xmax, epoch int) {
	f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLCapture] = fmt.Sprintf("%s|%d|%d|%d", flush, xmin, xmax, epoch)
}

func (f *crunchyReplicaFixture) cluster() *unstructured.Unstructured {
	f.t.Helper()
	return fetch(f.t, f.c.Deps, crunchyClusterGVK)
}

func (f *crunchyReplicaFixture) set(name string) *appsv1.StatefulSet {
	f.t.Helper()
	sts := &appsv1.StatefulSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: f.c.Cluster.Namespace, Name: name}, sts); err != nil {
		f.t.Fatal(err)
	}
	return sts
}

// reportPause plays Crunchy PGO: the condition that reports the pause, for the generation given or for the current one.
func (f *crunchyReplicaFixture) reportPause(generation ...int64) {
	f.t.Helper()
	obj := f.cluster()
	observed := obj.GetGeneration()
	if len(generation) > 0 {
		observed = generation[0]
	}
	condition, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.Condition{
		Type: "Progressing", Status: metav1.ConditionFalse, Reason: "Paused", ObservedGeneration: observed,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(obj.Object, []any{condition}, "status", "conditions"); err != nil {
		f.t.Fatal(err)
	}
	if err := k8sClient.Status().Update(context.Background(), obj); err != nil {
		f.t.Fatal(err)
	}
}

// removePod plays the kubelet: the pod of the instance is gone.
func (f *crunchyReplicaFixture) removePod(instance string) {
	f.t.Helper()
	pod := &corev1.Pod{}
	pod.Namespace, pod.Name = f.c.Cluster.Namespace, instance+"-0"
	if err := k8sClient.Delete(context.Background(), pod, client.GracePeriodSeconds(0)); err != nil {
		f.t.Fatal(err)
	}
}

// hold marks a StatefulSet as a stop that began, as the scale patch of session does.
func (f *crunchyReplicaFixture) hold(instance, session string) {
	f.t.Helper()
	sts := f.set(instance)
	sts.Annotations = map[string]string{AnnotationHeld: session}
	sts.Spec.Replicas = ptr.To(int32(0))
	if err := k8sClient.Update(context.Background(), sts); err != nil {
		f.t.Fatal(err)
	}
}

// reportScale plays the StatefulSet controller after a scale to zero: the status has no replica.
func (f *crunchyReplicaFixture) reportScale(instance string) {
	f.t.Helper()
	sts := f.set(instance)
	sts.Status.Replicas, sts.Status.ReadyReplicas = 0, 0
	if err := k8sClient.Status().Update(context.Background(), sts); err != nil {
		f.t.Fatal(err)
	}
}

// stopped plays the StatefulSet controller and the kubelet after a scale to zero.
func (f *crunchyReplicaFixture) stopped(instance string) {
	f.t.Helper()
	f.reportScale(instance)
	f.removePod(instance)
}

// stop calls Stop and wants this wait reason, or done for "".
func (f *crunchyReplicaFixture) stop(reason string) *Wait {
	f.t.Helper()
	wait, err := f.c.Stop(context.Background())
	if err != nil {
		f.t.Fatalf("Stop = %v", err)
	}
	if (wait == nil) != (reason == "") || (wait != nil && (wait.Reason != reason || wait.Message == "")) {
		f.t.Fatalf("Stop = %+v, want reason %q", wait, reason)
	}
	return wait
}

// toStopped takes the fixture through the whole stop of db-b.
func (f *crunchyReplicaFixture) toStopped() {
	f.t.Helper()
	f.stop(crunchyReplicaFreezingSource)
	f.reportPause()
	f.stop(crunchyReplicaWaitingForReplay)
	f.capture(crunchyReplicaTestFlush, 750, 750, 1000+crunchyReplicaCaptureGap)
	f.stop(crunchyReplicaStoppingReplica)
	f.stopped(crunchyReplicaTestB)
	f.stop("")
}

// versions is the resourceVersion of every object that a connector could write.
func (f *crunchyReplicaFixture) versions() []string {
	f.t.Helper()
	return []string{
		f.cluster().GetResourceVersion(), f.set(testInstance).ResourceVersion,
		f.set(crunchyReplicaTestB).ResourceVersion, f.set(crunchyReplicaTestC).ResourceVersion,
	}
}

func (f *crunchyReplicaFixture) captureFacts() []string {
	return []string{f.c.Facts[FactPrimaryFlushLSN], f.c.Facts[FactPrimaryXmax], f.c.Facts[FactPrimaryCaptureEpoch]}
}

func TestCrunchyReplicaCheck(t *testing.T) {
	ctx := context.Background()
	f := newCrunchyReplicaFixture(t)
	primary := f.answers[crunchyReplicaTestPrimary]
	relations, names := make([]string, 0, 11), make([]string, 0, 11)
	for i := range 11 {
		relations = append(relations, fmt.Sprintf("public|queue_%02d|r", i))
		names = append(names, fmt.Sprintf("app.public.queue_%02d", i))
	}
	primary["app: "+crunchyReplicaSQLUnlogged] = strings.Join(relations, "\n")
	primary["postgres: "+crunchyReplicaSQLUnlogged] = "audit|ids|S"
	primary[crunchyReplicaSQLSubscriptions] = "from_erp\nfrom_shop"
	// A pod with the labels of the cluster whose StatefulSet has another owner is not asked: it has no answers.
	foreign := platformtest.CrunchyCluster(f.c.Cluster.Namespace, "foreign")
	apply(t, foreign)
	apply(t, platformtest.InstanceSet(foreign, "db", "db-x"), platformtest.DatabasePod(f.c.Cluster.Namespace, "db", "db-x"))
	// A pod that is not ready is not asked.
	delete(f.answers, crunchyReplicaTestC+"-0")
	notReady := &corev1.Pod{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: f.c.Cluster.Namespace, Name: crunchyReplicaTestC + "-0"}, notReady); err != nil {
		t.Fatal(err)
	}
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	if err := k8sClient.Status().Update(ctx, notReady); err != nil {
		t.Fatal(err)
	}

	before := f.versions()
	losses, wait, err := f.c.Check(ctx)
	if wait != nil || err != nil {
		t.Fatalf("Check = %+v, %v", wait, err)
	}
	want := []string{
		"every change that the primary commits after the replica stopped is missing on the target",
		"12 unlogged relations are empty on the target, and unlogged sequences start again: " + strings.Join(names[:10], ", "),
		"2 enabled subscriptions start on the target and read the slots of the source: from_erp, from_shop",
		"a sequence can be up to 32 values ahead, and the statistics are those of the replica",
		"the source has one replica less and Crunchy PGO does not reconcile it until the copy ends",
	}
	if !slices.Equal(losses, want) {
		t.Errorf("losses = %q\nwant %q", losses, want)
	}
	if f.c.Facts[FactUnloggedRelations] != "12" || f.c.Facts[FactEnabledSubscriptions] != "2" {
		t.Errorf("facts = %v", f.c.Facts)
	}
	if len(f.writes.patches) != 0 || !slices.Equal(f.versions(), before) {
		t.Errorf("Check wrote to the API server: %v", f.writes.patches)
	}
	var databases []string
	for _, call := range f.exec.Calls {
		if call.Container != containerDatabase {
			t.Errorf("a call went to the container %s", call.Container)
		}
		if call.Argv[8] == crunchyReplicaSQLUnlogged {
			databases = append(databases, call.Pod+" "+call.Argv[6])
		}
	}
	if want := []string{"db-a-0 dbname='app'", "db-a-0 dbname='postgres'", "db-a-0 dbname='template1'"}; !slices.Equal(databases, want) {
		t.Errorf("the unlogged relations were read in %q, want %q", databases, want)
	}
}

func TestCrunchyReplicaCheckWithoutLosses(t *testing.T) {
	f := newCrunchyReplicaFixture(t)
	losses, wait, err := f.c.Check(context.Background())
	if wait != nil || err != nil || len(losses) != 3 {
		t.Fatalf("Check = %q, %+v, %v, want the three losses of every copy from a replica", losses, wait, err)
	}
	if f.c.Facts[FactUnloggedRelations] != "0" || f.c.Facts[FactEnabledSubscriptions] != "0" {
		t.Errorf("facts = %v", f.c.Facts)
	}
}

func TestCrunchyReplicaCheckWaitsAndRefuses(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, f *crunchyReplicaFixture, reason string) {
		t.Helper()
		losses, wait, err := f.c.Check(ctx)
		if err != nil || losses != nil || (wait == nil) != (reason == "") || (wait != nil && wait.Reason != reason) {
			t.Fatalf("Check = %q, %+v, %v, want the wait %q", losses, wait, err, reason)
		}
		if len(f.writes.patches) != 0 {
			t.Errorf("Check wrote: %v", f.writes.patches)
		}
	}

	t.Run("a source that is shut down", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		obj := f.cluster()
		_ = unstructured.SetNestedField(obj.Object, true, "spec", "shutdown")
		if err := k8sClient.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
		check(t, f, crunchyReplicaSourceNotRunning)
		if len(f.exec.Calls) != 0 {
			t.Errorf("Check ran SQL on a source that is shut down: %v", f.exec.Calls)
		}
	})

	t.Run("two primaries", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.answers[crunchyReplicaTestB+"-0"][crunchyReplicaSQLRecovery] = "f"
		check(t, f, crunchyReplicaNoReplica)
	})

	t.Run("no replica, until this session holds one", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.removePod(crunchyReplicaTestB)
		f.removePod(crunchyReplicaTestC)
		check(t, f, crunchyReplicaNoReplica)
		f.hold(crunchyReplicaTestB, crunchyReplicaTestOther)
		check(t, f, crunchyReplicaNoReplica)
		// A run that resumes finds its replica stopped already.
		f.hold(crunchyReplicaTestB, testSession)
		if losses, wait, err := f.c.Check(ctx); wait != nil || err != nil || len(losses) != 3 {
			t.Fatalf("Check with a held StatefulSet = %q, %+v, %v", losses, wait, err)
		}
	})

	t.Run("an instance without its claims", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		apply(t, platformtest.InstanceSet(f.cluster(), "db", "db-d"))
		_, _, err := f.c.Check(ctx)
		wantRefusal(t, err, ReasonVolumesUnsupported)
		if len(f.exec.Calls) != 0 {
			t.Errorf("Check ran SQL before the volume check: %v", f.exec.Calls)
		}
	})

	t.Run("no instance", func(t *testing.T) {
		d, _ := testDeps(t, "db")
		apply(t, platformtest.CrunchyCluster(d.Cluster.Namespace, "db"))
		_, _, err := (&crunchyReplica{d}).Check(ctx)
		wantRefusal(t, err, ReasonInstanceNotFound)
	})

	t.Run("no pod exec", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.c.Exec = nil
		if _, _, err := f.c.Check(ctx); !errors.Is(err, ErrNoExec) {
			t.Errorf("Check without pod exec = %v, want ErrNoExec", err)
		}
	})

	// statementError wants the error that the frame reports as a wait, for this database.
	statementError := func(t *testing.T, f *crunchyReplicaFixture, database, cause string) {
		t.Helper()
		_, wait, err := f.c.Check(ctx)
		failed, ok := errors.AsType[*StatementError](err)
		if wait != nil || !ok || failed.Pod != crunchyReplicaTestPrimary || failed.Database != database || !strings.Contains(err.Error(), cause) {
			t.Fatalf("Check = %+v, %v, want a StatementError for the database %s with %q", wait, err, database, cause)
		}
		if len(f.writes.patches) != 0 {
			t.Errorf("Check wrote: %v", f.writes.patches)
		}
	}

	t.Run("a statement that fails in one database", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		answer := f.exec.Answer
		f.exec.Answer = func(pod, container string, argv []string) ([]byte, error) {
			if argv[6] == crunchyReplicaTestApp {
				return nil, errors.New(`psql: error: FATAL: permission denied for database "app"`)
			}
			return answer(pod, container, argv)
		}
		statementError(t, f, "app", "permission denied")
	})

	t.Run("a relation name with a line break", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.answers[crunchyReplicaTestPrimary]["postgres: "+crunchyReplicaSQLUnlogged] = "public|two\nlines|r"
		statementError(t, f, "postgres", `"public|two"`)
	})

	// The name of a database comes from pg_database, where a role with CREATEDB writes it.
	t.Run("a database name that is a connection string", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		const hostile = "host=198.51.100.7 port=5432 dbname=postgres"
		f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLDatabases] = "app\n" + hostile + "\npostgres"
		if _, wait, err := f.c.Check(ctx); wait != nil || err != nil {
			t.Fatalf("Check = %+v, %v", wait, err)
		}
		var read []string
		for _, call := range f.exec.Calls {
			if call.Argv[8] == crunchyReplicaSQLUnlogged {
				read = append(read, call.Argv[6])
			}
		}
		if want := []string{crunchyReplicaTestApp, "dbname='" + hostile + "'", "dbname='postgres'"}; !slices.Equal(read, want) {
			t.Errorf("psql got -d %q, want %q: a value that is not one quoted parameter is a connection string of somebody else", read, want)
		}
	})
}

// The whole stop, one call at a time: the freeze, the two captures, the replay, the scale and the wait for the pod.
func TestCrunchyReplicaStop(t *testing.T) {
	f := newCrunchyReplicaFixture(t)
	setPatches := func() int {
		return len(slices.DeleteFunc(slices.Clone(f.writes.patches), func(p crunchyReplicaPatch) bool { return p.kind != crunchyReplicaTestSet }))
	}

	// The freeze comes first: one patch with the claim and the pause, and no SQL and no scale before PGO reports it.
	f.stop(crunchyReplicaFreezingSource)
	if len(f.writes.patches) != 1 || f.writes.patches[0].kind != crunchyReplicaTestKind {
		t.Fatalf("patches after the first call = %v", f.writes.patches)
	}
	for _, part := range []string{`"paused":true`, `"` + AnnotationClaim + `":"` + testSession + `"`, `"resourceVersion"`} {
		if !strings.Contains(f.writes.patches[0].body, part) {
			t.Errorf("the freeze patch %s lacks %s", f.writes.patches[0].body, part)
		}
	}
	f.stop(crunchyReplicaFreezingSource)
	// A report for the generation before the pause is not a report of this pause.
	f.reportPause(f.cluster().GetGeneration() - 1)
	f.stop(crunchyReplicaFreezingSource)
	if len(f.writes.patches) != 1 || len(f.exec.Calls) != 0 {
		t.Fatalf("Stop went on before the pause was reported: patches %v, calls %v", f.writes.patches, f.exec.Calls)
	}
	f.reportPause()

	// The first capture never scales.
	f.stop(crunchyReplicaWaitingForReplay)
	if got, want := f.captureFacts(), []string{crunchyReplicaTestFlush, "750", "1000"}; !slices.Equal(got, want) {
		t.Errorf("facts of the first capture = %q, want %q", got, want)
	}
	// A second capture less than two seconds later is too early, and leaves the facts.
	f.capture("0/12000100", 750, 750, 1001)
	f.stop(crunchyReplicaWaitingForReplay)
	if got, want := f.captureFacts(), []string{crunchyReplicaTestFlush, "750", "1000"}; !slices.Equal(got, want) {
		t.Errorf("facts after an early capture = %q, want %q", got, want)
	}
	// Another xmax: a transaction got an id, so this capture is a first one again.
	f.capture("0/12000200", 751, 751, 1010)
	f.stop(crunchyReplicaWaitingForReplay)
	if got, want := f.captureFacts(), []string{"0/12000200", "751", "1010"}; !slices.Equal(got, want) {
		t.Errorf("facts after a capture with another xmax = %q, want %q", got, want)
	}
	// An open transaction removes the capture.
	f.capture("0/12000300", 751, 752, 1020)
	f.stop(crunchyReplicaWaitingForTransactions)
	if _, found := f.c.Facts[FactPrimaryXmax]; found || len(f.c.Facts[FactPrimaryFlushLSN]+f.c.Facts[FactPrimaryCaptureEpoch]) != 0 {
		t.Errorf("an open transaction left the capture facts: %v", f.c.Facts)
	}
	f.capture("0/12000400", 752, 752, 1030)
	f.stop(crunchyReplicaWaitingForReplay)
	if setPatches() != 0 {
		t.Fatalf("a first capture scaled: %v", f.writes.patches)
	}

	// The second capture gives the position. db-b does not stream, so db-c is the replica, and it is behind.
	const flush = "0/12000500"
	f.capture(flush, 752, 752, 1032)
	f.answers[crunchyReplicaTestB+"-0"][crunchyReplicaSQLReceiver] = ""
	f.answers[crunchyReplicaTestC+"-0"][crunchyReplicaReplaySQL(flush)] = "f|0/12000450"
	wait := f.stop(crunchyReplicaWaitingForReplay)
	if !strings.Contains(wait.Message, flush) || !strings.Contains(wait.Message, "0/12000450") {
		t.Errorf("the wait does not name both positions: %s", wait.Message)
	}
	if got, want := f.captureFacts(), []string{"0/12000400", "752", "1030"}; !slices.Equal(got, want) || setPatches() != 0 {
		t.Fatalf("a replica that is behind changed the facts to %q or was scaled: %v", got, f.writes.patches)
	}

	// The replica replayed the position: the scale patch carries the mark, under the resourceVersion that was read.
	f.answers[crunchyReplicaTestC+"-0"][crunchyReplicaReplaySQL(flush)] = "t|0/12000500"
	f.stop(crunchyReplicaStoppingReplica)
	scale := f.writes.patches[len(f.writes.patches)-1]
	if setPatches() != 1 || scale.kind != crunchyReplicaTestSet || scale.name != crunchyReplicaTestC {
		t.Fatalf("patches after the scale = %v", f.writes.patches)
	}
	for _, part := range []string{`"replicas":0`, `"` + AnnotationHeld + `":"` + testSession + `"`, `"` + AnnotationCapture + `":`, `"resourceVersion"`} {
		if !strings.Contains(scale.body, part) {
			t.Errorf("the scale patch %s lacks %s", scale.body, part)
		}
	}
	if sts := f.set(crunchyReplicaTestC); *sts.Spec.Replicas != 0 || sts.Annotations[AnnotationHeld] != testSession {
		t.Errorf("db-c after the scale: replicas %d, annotations %v", *sts.Spec.Replicas, sts.Annotations)
	}
	if sts := f.set(crunchyReplicaTestB); *sts.Spec.Replicas != 1 || len(sts.Annotations) != 0 {
		t.Errorf("db-b was touched: replicas %d, annotations %v", *sts.Spec.Replicas, sts.Annotations)
	}
	wantFacts := map[string]string{
		FactSourceMode: v1beta1.ProxySourceReplica, FactSourceInstanceName: crunchyReplicaTestC,
		FactPrimaryFlushLSN: flush, FactReplicaReplayLSN: flush, FactPrimaryXmax: "752", FactPrimaryCaptureEpoch: "1030",
	}
	if !maps.Equal(f.c.Facts, wantFacts) {
		t.Errorf("facts = %v, want %v", f.c.Facts, wantFacts)
	}

	// From here Stop only waits for the pod: no SQL, no patch.
	calls, patches := len(f.exec.Calls), len(f.writes.patches)
	wait = f.stop(crunchyReplicaStoppingReplica)
	if !strings.Contains(wait.Message, crunchyReplicaTestC) {
		t.Errorf("the wait does not name the StatefulSet: %s", wait.Message)
	}
	// The status alone does not free the volumes: the pod is still there.
	f.reportScale(crunchyReplicaTestC)
	f.stop(crunchyReplicaStoppingReplica)
	f.removePod(crunchyReplicaTestC)
	f.stop("")
	f.stop("")
	if len(f.exec.Calls) != calls || len(f.writes.patches) != patches {
		t.Errorf("Stop ran SQL or patched after the scale: calls %v, patches %v", f.exec.Calls[calls:], f.writes.patches[patches:])
	}
}

// crunchyReplicaEdit changes the cluster object as somebody else does, not through the connector.
func crunchyReplicaEdit(t *testing.T, f *crunchyReplicaFixture, mutate func(*unstructured.Unstructured)) {
	t.Helper()
	obj := f.cluster()
	mutate(obj)
	if err := k8sClient.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func TestCrunchyReplicaStopWaits(t *testing.T) {
	ctx := context.Background()
	// frozen is a fixture whose pause this session set and PGO reported.
	frozen := func(t *testing.T) *crunchyReplicaFixture {
		t.Helper()
		f := newCrunchyReplicaFixture(t)
		f.stop(crunchyReplicaFreezingSource)
		f.reportPause()
		return f
	}
	untouched := func(t *testing.T, f *crunchyReplicaFixture, patches int) {
		t.Helper()
		if len(f.writes.patches) != patches {
			t.Errorf("patches = %v, want %d", f.writes.patches, patches)
		}
	}

	t.Run("a pause of somebody else", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		crunchyReplicaEdit(t, f, func(o *unstructured.Unstructured) { _ = unstructured.SetNestedField(o.Object, true, "spec", "paused") })
		f.reportPause()
		f.stop(crunchyReplicaSourceAlreadyPaused)
		untouched(t, f, 0)
		if len(f.exec.Calls) != 0 {
			t.Errorf("Stop ran SQL behind the pause of somebody else: %v", f.exec.Calls)
		}
	})

	t.Run("the claim of another session", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		crunchyReplicaEdit(t, f, func(o *unstructured.Unstructured) {
			o.SetAnnotations(map[string]string{AnnotationClaim: crunchyReplicaTestOther})
		})
		f.stop(ReasonClaimedByOtherSession)
		untouched(t, f, 0)
	})

	t.Run("no replica that streams", func(t *testing.T) {
		f := frozen(t)
		f.answers[crunchyReplicaTestB+"-0"][crunchyReplicaSQLReceiver] = "startup"
		f.answers[crunchyReplicaTestC+"-0"][crunchyReplicaSQLReceiver] = ""
		f.stop(crunchyReplicaNoReplica)
		untouched(t, f, 1)
	})

	t.Run("no primary, and two primaries", func(t *testing.T) {
		f := frozen(t)
		f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLRecovery] = "t"
		f.stop(crunchyReplicaNoReplica)
		f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLRecovery] = "f"
		f.answers[crunchyReplicaTestB+"-0"][crunchyReplicaSQLRecovery] = "f"
		f.stop(crunchyReplicaNoReplica)
		untouched(t, f, 1)
		if len(f.c.Facts) != 0 {
			t.Errorf("Stop took a capture without one primary: %v", f.c.Facts)
		}
	})

	t.Run("a StatefulSet that somebody scaled is not the replica", func(t *testing.T) {
		f := frozen(t)
		sts := f.set(crunchyReplicaTestB)
		sts.Spec.Replicas = ptr.To(int32(0))
		if err := k8sClient.Update(ctx, sts); err != nil {
			t.Fatal(err)
		}
		f.stop(crunchyReplicaWaitingForReplay)
		f.capture(crunchyReplicaTestFlush, 750, 750, 1002)
		f.stop(crunchyReplicaStoppingReplica)
		if got := f.writes.patches[len(f.writes.patches)-1].name; got != crunchyReplicaTestC {
			t.Errorf("the scale went to %s, want db-c", got)
		}
	})

	t.Run("a position that is no position never reaches SQL", func(t *testing.T) {
		f := frozen(t)
		f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLCapture] = "0/12'; drop table x; --|750|750|1000"
		_, err := f.c.Stop(ctx)
		if failed, ok := errors.AsType[*StatementError](err); !ok || failed.Pod != crunchyReplicaTestPrimary || failed.Database != "postgres" {
			t.Fatalf("Stop with a flush position that is no position = %v, want a StatementError of the primary", err)
		}
		untouched(t, f, 1)
		if len(f.c.Facts) != 0 {
			t.Errorf("facts = %v", f.c.Facts)
		}
	})

	t.Run("a scale that loses a race is an error, and the next call starts again", func(t *testing.T) {
		f := frozen(t)
		f.stop(crunchyReplicaWaitingForReplay)
		f.capture(crunchyReplicaTestFlush, 750, 750, 1002)
		// The StatefulSet changes between the read and the patch of the connector.
		answer := f.exec.Answer
		f.exec.Answer = func(pod, container string, argv []string) ([]byte, error) {
			if argv[8] == crunchyReplicaReplaySQL(crunchyReplicaTestFlush) {
				sts := f.set(crunchyReplicaTestB)
				sts.Labels["touched"] = "yes"
				if err := k8sClient.Update(ctx, sts); err != nil {
					t.Error(err)
				}
			}
			return answer(pod, container, argv)
		}
		if _, err := f.c.Stop(ctx); !apierrors.IsConflict(err) {
			t.Fatalf("Stop on a StatefulSet that changed = %v, want a conflict", err)
		}
		if sts := f.set(crunchyReplicaTestB); *sts.Spec.Replicas != 1 || sts.Annotations[AnnotationHeld] != "" {
			t.Errorf("a patch from a stale read went through: %v", sts)
		}
	})
}

// A Migration that resumes has no facts. It finds the mark of its session and only waits.
func TestCrunchyReplicaStopResumes(t *testing.T) {
	f := newCrunchyReplicaFixture(t)
	crunchyReplicaEdit(t, f, func(o *unstructured.Unstructured) {
		o.SetAnnotations(map[string]string{AnnotationClaim: testSession})
		_ = unstructured.SetNestedField(o.Object, true, "spec", "paused")
	})
	f.hold(crunchyReplicaTestB, testSession)
	wait := f.stop(crunchyReplicaStoppingReplica)
	if !strings.Contains(wait.Message, crunchyReplicaTestB) {
		t.Errorf("the wait does not name the StatefulSet: %s", wait.Message)
	}
	// A pod that is gone is not enough while the StatefulSet still counts a replica.
	f.removePod(crunchyReplicaTestB)
	f.stop(crunchyReplicaStoppingReplica)
	f.reportScale(crunchyReplicaTestB)
	f.stop("")
	if len(f.writes.patches) != 0 || len(f.exec.Calls) != 0 {
		t.Errorf("the resume path froze, scaled or ran SQL: patches %v, calls %v", f.writes.patches, f.exec.Calls)
	}
	want := map[string]string{FactSourceMode: v1beta1.ProxySourceReplica, FactSourceInstanceName: crunchyReplicaTestB}
	if !maps.Equal(f.c.Facts, want) {
		t.Errorf("facts = %v, want %v", f.c.Facts, want)
	}
}

// A Migration that resumes after a failed send Job is the documented path. It took no capture, and
// its release must still say how many transaction ids the primary used after the stop.
func TestCrunchyReplicaResumeKeepsTheCapture(t *testing.T) {
	ctx := context.Background()
	f := newCrunchyReplicaFixture(t)
	f.toStopped()
	first := maps.Clone(f.c.Facts)
	const capture = `{"primaryFlushLSN":"0/12000000","primaryXmax":"750","replicaReplayLSN":"0/12000000"}`
	if got := f.set(crunchyReplicaTestB).Annotations[AnnotationCapture]; got != capture {
		t.Errorf("the scale patch kept the capture %q, want %q", got, capture)
	}

	resumed := &crunchyReplica{f.c.Deps}
	resumed.Facts = map[string]string{}
	calls := len(f.exec.Calls)
	if wait, err := resumed.Stop(ctx); wait != nil || err != nil {
		t.Fatalf("Stop of the run that resumes = %+v, %v", wait, err)
	}
	if len(f.exec.Calls) != calls {
		t.Errorf("the resume path ran SQL: %v", f.exec.Calls[calls:])
	}
	for _, fact := range []string{FactPrimaryFlushLSN, FactPrimaryXmax, FactReplicaReplayLSN} {
		if resumed.Facts[fact] == "" || resumed.Facts[fact] != first[fact] {
			t.Errorf("fact %s of the run that resumes = %q, and the run that stopped the replica had %q", fact, resumed.Facts[fact], first[fact])
		}
	}
	// The primary used 150 transaction ids since the capture.
	f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLXmax] = "900"
	if wait, err := resumed.Release(ctx, true); wait != nil || err != nil {
		t.Fatalf("Release = %+v, %v", wait, err)
	}
	if got := resumed.Facts[FactPrimaryXidsAfterStop]; got != "150" {
		t.Errorf("primaryXidsAfterStop of the run that resumes = %q, want 150: facts %v", got, resumed.Facts)
	}
	if a := f.set(crunchyReplicaTestB).Annotations; len(a) != 0 {
		t.Errorf("the release left annotations on the StatefulSet: %v", a)
	}

	// The annotation is text that anybody with access to the StatefulSet can write: only two positions and a number become facts.
	for _, broken := range []string{
		"", "750", `{"primaryFlushLSN":"0/1","primaryXmax":"many","replicaReplayLSN":"0/1"}`,
		`{"primaryFlushLSN":"0/1'; drop table x; --","primaryXmax":"750","replicaReplayLSN":"0/1"}`,
		`{"primaryFlushLSN":"0/1","primaryXmax":"750"}`,
	} {
		c := &crunchyReplica{Deps{Facts: map[string]string{}}}
		c.restoreCapture(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{AnnotationCapture: broken}}})
		if len(c.Facts) != 0 {
			t.Errorf("the annotation %q became the facts %v", broken, c.Facts)
		}
	}
}

// Nobody proved that the claim annotation outlives every write to the cluster object. Without it the
// release gave nothing back: the run completed, and the source stayed paused with the replica at zero.
func TestCrunchyReplicaTakesALostClaimAgain(t *testing.T) {
	ctx := context.Background()
	loseClaim := func(t *testing.T, f *crunchyReplicaFixture) {
		t.Helper()
		crunchyReplicaEdit(t, f, func(o *unstructured.Unstructured) { o.SetAnnotations(nil) })
	}
	givenBack := func(t *testing.T, f *crunchyReplicaFixture) {
		t.Helper()
		if value, found := f.paused(); value || !found {
			t.Errorf("spec.paused after the release = %v, found %v: nobody gives the replica back", value, found)
		}
		if a := f.cluster().GetAnnotations(); a[AnnotationClaim] != "" || a[AnnotationCompleted] != testSession {
			t.Errorf("annotations of the cluster after the release = %v", a)
		}
		if a := f.set(crunchyReplicaTestB).Annotations; len(a) != 0 {
			t.Errorf("annotations of db-b after the release = %v", a)
		}
	}

	t.Run("in the Stop of a run that resumes", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		loseClaim(t, f)
		resumed := &crunchyReplica{f.c.Deps}
		resumed.Facts = map[string]string{}
		before := len(f.writes.patches)
		for range 2 {
			if wait, err := resumed.Stop(ctx); wait != nil || err != nil {
				t.Fatalf("Stop of the run that resumes = %+v, %v", wait, err)
			}
		}
		got := f.writes.patches[before:]
		if len(got) != 1 || got[0].kind != crunchyReplicaTestKind || strings.Contains(got[0].body, "spec") ||
			!strings.Contains(got[0].body, `"`+AnnotationClaim+`":"`+testSession+`"`) {
			t.Fatalf("patches of the Stop that resumes = %v, want one patch with the claim alone", got)
		}
		if value, _ := f.paused(); !value {
			t.Error("Stop lifted the pause")
		}
		if wait, err := resumed.Release(ctx, true); wait != nil || err != nil {
			t.Fatalf("Release = %+v, %v", wait, err)
		}
		givenBack(t, f)
	})

	t.Run("in the Release of the run that stopped the replica", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		loseClaim(t, f)
		f.release(true)
		givenBack(t, f)
	})

	t.Run("not from another session, and not without the mark", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		crunchyReplicaEdit(t, f, func(o *unstructured.Unstructured) {
			o.SetAnnotations(map[string]string{AnnotationClaim: crunchyReplicaTestOther})
		})
		before := len(f.writes.patches)
		f.stop(ReasonClaimedByOtherSession)
		f.release(true)
		if got := f.writes.patches[before:]; len(got) != 1 || got[0].kind != crunchyReplicaTestSet {
			t.Errorf("patches on a cluster that another session holds = %v, want the removal of the mark alone", got)
		}
		if value, _ := f.paused(); !value || f.cluster().GetAnnotations()[AnnotationClaim] != crunchyReplicaTestOther {
			t.Error("the release changed a cluster object that another session holds")
		}

		// No mark: a pause without a claim is the pause of somebody else.
		loseClaim(t, f)
		before = len(f.writes.patches)
		f.stop(crunchyReplicaSourceAlreadyPaused)
		f.release(true)
		if got := f.writes.patches[before:]; len(got) != 0 {
			t.Errorf("patches without the mark and without the claim = %v", got)
		}
	})
}

func TestCrunchyReplicaVolumes(t *testing.T) {
	ctx := context.Background()
	f := newCrunchyReplicaFixture(t)
	_, err := f.c.Volumes(ctx)
	wantRefusal(t, err, ReasonInstanceNotFound)
	f.hold(crunchyReplicaTestC, crunchyReplicaTestOther)
	_, err = f.c.Volumes(ctx)
	wantRefusal(t, err, ReasonInstanceNotFound)

	f.hold(crunchyReplicaTestB, testSession)
	got, err := f.c.Volumes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: "db-b-pgdata", Directory: testDataDir},
		PGWAL:  &v1beta1.ProxyVolume{ClaimName: "db-b-pgwal", Directory: testWALDir},
	}
	if got.PGData != want.PGData || got.PGWAL == nil || *got.PGWAL != *want.PGWAL {
		t.Errorf("Volumes = %+v, want %+v", got, want)
	}
	if len(f.writes.patches) != 0 {
		t.Errorf("Volumes wrote: %v", f.writes.patches)
	}
}

// release calls Release and wants it done.
func (f *crunchyReplicaFixture) release(completed bool) {
	f.t.Helper()
	if wait, err := f.c.Release(context.Background(), completed); wait != nil || err != nil {
		f.t.Fatalf("Release = %+v, %v", wait, err)
	}
}

// paused reads spec.paused of the cluster object: its value, and if the field is there.
func (f *crunchyReplicaFixture) paused() (value, found bool) {
	f.t.Helper()
	value, found, _ = unstructured.NestedBool(f.cluster().Object, "spec", "paused")
	return value, found
}

func TestCrunchyReplicaRelease(t *testing.T) {
	t.Run("after a copy", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		f.answers[crunchyReplicaTestPrimary][crunchyReplicaSQLXmax] = "753"
		stop := len(f.writes.patches)
		f.release(true)

		// The mark goes first, then the claim and the pause in one patch. Nothing writes spec.replicas.
		got := f.writes.patches[stop:]
		if len(got) != 2 || got[0].kind != crunchyReplicaTestSet || got[0].name != crunchyReplicaTestB || got[1].kind != crunchyReplicaTestKind {
			t.Fatalf("patches of the release = %v", got)
		}
		if !strings.Contains(got[0].body, `"`+AnnotationHeld+`":null`) || strings.Contains(got[0].body, "spec") {
			t.Errorf("the StatefulSet patch is %s, want the removal of the mark and nothing of the spec", got[0].body)
		}
		for _, part := range []string{`"paused":false`, `"` + AnnotationClaim + `":null`, `"` + AnnotationCompleted + `":"` + testSession + `"`} {
			if !strings.Contains(got[1].body, part) {
				t.Errorf("the cluster patch %s lacks %s", got[1].body, part)
			}
		}
		if sts := f.set(crunchyReplicaTestB); *sts.Spec.Replicas != 0 || len(sts.Annotations) != 0 {
			t.Errorf("db-b after the release: replicas %d, annotations %v: Crunchy PGO starts the replica, not the operator",
				*sts.Spec.Replicas, sts.Annotations)
		}
		if value, found := f.paused(); value || !found {
			t.Errorf("spec.paused after the release = %v, found %v", value, found)
		}
		if a := f.cluster().GetAnnotations(); a[AnnotationClaim] != "" || a[AnnotationCompleted] != testSession {
			t.Errorf("annotations after the release = %v", a)
		}
		if f.c.Facts[FactPrimaryXidsAfterStop] != "3" {
			t.Errorf("primaryXidsAfterStop = %q, want 3", f.c.Facts[FactPrimaryXidsAfterStop])
		}

		// A second release finds nothing of this session.
		f.release(true)
		if len(f.writes.patches) != stop+2 {
			t.Errorf("a second release wrote: %v", f.writes.patches[stop+2:])
		}
	})

	t.Run("of an aborted run, without SQL", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		f.exec.Answer = nil
		f.release(false)
		if _, found := f.c.Facts[FactPrimaryXidsAfterStop]; found {
			t.Errorf("a failed read wrote the fact: %v", f.c.Facts)
		}
		if value, found := f.paused(); value || !found || f.set(crunchyReplicaTestB).Annotations[AnnotationHeld] != "" {
			t.Error("a release without SQL did not give the replica back")
		}
		if a := f.cluster().GetAnnotations(); a[AnnotationClaim] != "" || a[AnnotationCompleted] != "" {
			t.Errorf("annotations after the release of an aborted run = %v", a)
		}
	})

	t.Run("a primary that did not use an id", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.toStopped()
		f.release(true)
		if f.c.Facts[FactPrimaryXidsAfterStop] != "0" {
			t.Errorf("primaryXidsAfterStop = %q, want 0", f.c.Facts[FactPrimaryXidsAfterStop])
		}
	})

}

// A release gives back what the session took, and nothing else.
func TestCrunchyReplicaReleaseWithoutStop(t *testing.T) {
	ctx := context.Background()

	t.Run("after the freeze alone", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		f.stop(crunchyReplicaFreezingSource)
		f.release(false)
		if value, found := f.paused(); value || !found || f.cluster().GetAnnotations()[AnnotationClaim] != "" {
			t.Error("the release left the pause or the claim")
		}
		if len(f.writes.patches) != 2 || len(f.exec.Calls) != 0 {
			t.Errorf("patches %v, calls %v", f.writes.patches, f.exec.Calls)
		}
	})

	t.Run("of a run that took nothing", func(t *testing.T) {
		f := newCrunchyReplicaFixture(t)
		// The pause and the stopped replica of somebody else stay.
		obj := f.cluster()
		_ = unstructured.SetNestedField(obj.Object, true, "spec", "paused")
		if err := k8sClient.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
		f.hold(crunchyReplicaTestC, crunchyReplicaTestOther)
		f.release(false)
		if value, _ := f.paused(); !value || f.set(crunchyReplicaTestC).Annotations[AnnotationHeld] != crunchyReplicaTestOther || len(f.writes.patches) != 0 {
			t.Errorf("the release changed what it did not take: %v", f.writes.patches)
		}
	})

	t.Run("without the cluster object", func(t *testing.T) {
		d, _ := testDeps(t, "gone")
		if _, err := (&crunchyReplica{d}).Release(ctx, true); !apierrors.IsNotFound(err) {
			t.Errorf("Release = %v, want NotFound, which the caller counts as released", err)
		}
	})
}

// The never-start rule: no patch names spec.shutdown, and the only replicas value is 0.
func TestCrunchyReplicaNeverStarts(t *testing.T) {
	bad := []crunchyReplicaPatch{
		{crunchyReplicaTestKind, "db", `{"spec":{"shutdown":false}}`},
		{crunchyReplicaTestKind, "db", `{"spec":{"shutdown":true}}`},
		{crunchyReplicaTestSet, crunchyReplicaTestB, `{"spec":{"replicas":1}}`},
		{crunchyReplicaTestSet, crunchyReplicaTestB, `{"spec": {"replicas": 2}}`},
	}
	if got := crunchyReplicaStartPatches(bad); len(got) != len(bad) {
		t.Fatalf("the check lets a start through: it found %q", got)
	}

	f := newCrunchyReplicaFixture(t)
	f.toStopped()
	if wait, err := f.c.Release(context.Background(), true); wait != nil || err != nil {
		t.Fatalf("Release = %+v, %v", wait, err)
	}
	got := make([]string, 0, len(f.writes.patches))
	for _, p := range f.writes.patches {
		got = append(got, p.kind+" "+p.name)
	}
	want := []string{"PostgresCluster db", "StatefulSet db-b", "StatefulSet db-b", "PostgresCluster db"}
	if !slices.Equal(got, want) {
		t.Errorf("patches of a whole run = %q, want %q", got, want)
	}
	if bad := crunchyReplicaStartPatches(f.writes.patches); len(bad) != 0 {
		t.Errorf("a whole run sent %q", bad)
	}
	if shutdown, found, _ := unstructured.NestedBool(f.cluster().Object, "spec", "shutdown"); shutdown || found {
		t.Error("spec.shutdown was written")
	}
}
