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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const (
	testSession    = "move-01"
	testIdentifier = "7715852956029782674"
	testDataDir    = "pg17"
	testWALDir     = "pg17_wal"
	testInstance   = "db-a"
	testPod        = "db-a-0"
)

var k8sClient client.Client // not cached

// TestMain starts one API server with the fake CRDs for every test of the package.
// It needs KUBEBUILDER_ASSETS, as the suite of the controller does.
func TestMain(m *testing.M) {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("testdata", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	code := 1
	cfg, err := env.Start()
	if err == nil {
		k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	}
	if err == nil {
		code = m.Run()
	} else {
		fmt.Fprintln(os.Stderr, "envtest:", err)
	}
	if err := env.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "envtest stop:", err)
	}
	os.Exit(code)
}

// testDeps makes a new namespace and returns Deps for a cluster of that name in it, with a fake Execer.
func testDeps(t *testing.T, cluster string) (Deps, *platformtest.Exec) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "platform-"}}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		t.Fatal(err)
	}
	exec := &platformtest.Exec{}
	return Deps{
		Reader:  k8sClient,
		Client:  k8sClient,
		Exec:    exec,
		Cluster: types.NamespacedName{Namespace: ns.Name, Name: cluster},
		Session: testSession,
		Facts:   map[string]string{},
	}, exec
}
