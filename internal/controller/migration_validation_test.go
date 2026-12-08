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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/ydixken/pgcopydb-operator/api/v1alpha1"
	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/conn"
)

// testOwnerRole is the role the ownerAfterRestore rules are exercised with.
const testOwnerRole = "app_owner"

const reservedSlotSuffix = "slotName must not end in _w<digits> or _t<digits>"

// Exercises the CRD CEL rules through the envtest apiserver: the schema in
// config/crd/bases is what real clusters enforce, so this is where a broken
// rule would surface.
var _ = Describe("Migration CRD validation", func() {
	ctx := context.Background()

	It("admits partial table policies, rejects invalid modes and preserves their immutability", func() {
		const cache = "app.cache"
		m := validMigration("val-partial-tables")
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true,
			UnloggedTables:   []v1beta1.UnloggedTable{{Table: cache, Mode: v1beta1.UnloggedSchemaOnly}},
			InsertOnlyTables: []string{"app.events"},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		base := m.DeepCopy()
		m.Spec.Follow.UnloggedTables[0].Mode = v1beta1.UnloggedCopyOnce
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, m))).To(BeTrue())
		m = base.DeepCopy()
		m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeTables: []string{"app.items"}}
		Expect(apierrors.IsInvalid(k8sClient.Update(ctx, m))).To(BeTrue())
		Expect(k8sClient.Delete(ctx, base)).To(Succeed())

		m = validMigration("val-partial-invalid")
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true,
			UnloggedTables: []v1beta1.UnloggedTable{{Table: cache, Mode: "Ignore"}},
		}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, m))).To(BeTrue())
		m.Spec.Follow.UnloggedTables[0].Mode = v1beta1.UnloggedCopyOnce
		m.Spec.Follow.Publication = "foreign"
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, m))).To(BeTrue())
	})

	It("rejects wal2jsonNumericAsString under any non-wal2json plugin", func() {
		m := validMigration("val-wal2json-reject")
		// Plugin left empty: defaulting fills in pgoutput before validation.
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Wal2jsonNumericAsString: true}
		err := k8sClient.Create(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("set plugin: wal2json"))
	})

	It("rejects an applyGroupTransactions below 1", func() {
		m := validMigration("val-apply-group-reject")
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, ApplyGroupTransactions: -1}
		err := k8sClient.Create(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("applyGroupTransactions"))
	})

	It("accepts wal2jsonNumericAsString with plugin wal2json", func() {
		m := validMigration("val-wal2json-accept")
		m.Spec.Follow = &v1beta1.FollowOptions{
			Enabled: true, Plugin: v1beta1.PluginWal2json, Wal2jsonNumericAsString: true,
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		// Never reconciled, so no finalizer blocks the cleanup delete.
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
	})

	// One entry per admission rule, plus accept-side controls proving a rule
	// is not overbroad. wantErr "" means the spec must be admitted.
	slot := func(name string) func(*v1beta1.Migration) {
		return func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, SlotName: name}
		}
	}
	filters := func(f *v1beta1.Filters) func(*v1beta1.Migration) {
		return func(m *v1beta1.Migration) { m.Spec.Clone.Filters = f }
	}
	rehearse := func(follow *v1beta1.FollowOptions, mode v1beta1.CutoverMode) func(*v1beta1.Migration) {
		return func(m *v1beta1.Migration) {
			m.Spec.Follow = follow
			m.Spec.Cutover.Mode = mode
			m.Spec.Verification = &v1beta1.VerificationOptions{Rehearsal: true}
		}
	}
	owner := func(name string) func(*v1beta1.Migration) {
		return func(m *v1beta1.Migration) {
			m.Spec.Clone.NoOwner = true
			m.Spec.Clone.OwnerAfterRestore = name
		}
	}
	DescribeTable("create-time rules",
		func(name string, mutate func(*v1beta1.Migration), wantErr string) {
			m := validMigration(name)
			mutate(m)
			err := k8sClient.Create(ctx, m)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		Entry("connection with both inline fields and uriSecretRef", "cel-conn-both",
			func(m *v1beta1.Migration) {
				m.Spec.Source.URISecretRef = &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "dsn"}, Key: "value",
				}
			}, "set exactly one of secretRef, uriSecretRef"),
		Entry("connection with only a database field", "cel-conn-neither",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{Database: testDB}
			}, "inline form needs both host and username"),
		// The port keeps the connection in the request: omitzero leaves an empty
		// one out, and the proxy block below covers that answer.
		Entry("connection with no form at all", "cel-conn-empty",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{Port: 5432}
			}, "set exactly one of secretRef, uriSecretRef"),
		Entry("connection with host but no username", "cel-conn-inline-partial",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{Host: "partial.example.com"}
			}, "inline form needs both host and username"),
		Entry("uriSecretRef-only connections on both sides", "cel-conn-uri-only",
			func(m *v1beta1.Migration) {
				uri := func(name string) v1beta1.PostgresConnection {
					return v1beta1.PostgresConnection{URISecretRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: name}, Key: "value",
					}}
				}
				m.Spec.Source = uri("src-dsn")
				m.Spec.Target = uri("tgt-dsn")
			}, ""),
		Entry("connection with both inline fields and secretRef", "cel-conn-secretref-inline",
			func(m *v1beta1.Migration) {
				m.Spec.Source.SecretRef = &v1beta1.ConnectionSecret{Name: "conn"}
			}, "set exactly one of secretRef, uriSecretRef"),
		Entry("connection with both secretRef and uriSecretRef", "cel-conn-secretref-uri",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{
					SecretRef: &v1beta1.ConnectionSecret{Name: "conn"},
					URISecretRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: "conn-dsn"}, Key: "conninfo",
					},
				}
			}, "set exactly one of secretRef, uriSecretRef"),
		Entry("connection with secretRef and a stray inline database", "cel-conn-secretref-stray-inline",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{
					SecretRef: &v1beta1.ConnectionSecret{Name: "stray-conn"},
					Database:  testDB,
				}
			}, "set exactly one of secretRef, uriSecretRef"),
		Entry("secretRef-only connections on both sides", "cel-conn-secretref-only",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "src-conn"}}
				m.Spec.Target = v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "tgt-conn"}}
			}, ""),
		Entry("superuserSecretRef next to an inline connection", "cel-conn-superuser-inline",
			func(m *v1beta1.Migration) {
				m.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "src-admin"}
			}, ""),
		Entry("superuserSecretRef next to a secretRef connection", "cel-conn-superuser-secretref",
			func(m *v1beta1.Migration) {
				m.Spec.Source = v1beta1.PostgresConnection{
					SecretRef:          &v1beta1.ConnectionSecret{Name: "super-conn"},
					SuperuserSecretRef: &v1beta1.ConnectionSecret{Name: "conn-admin"},
				}
			}, ""),
		Entry("includeOnlyTables with excludeTables", "cel-filter-tables",
			filters(&v1beta1.Filters{IncludeOnlyTables: []string{"public.t1"}, ExcludeTables: []string{"public.t2"}}),
			"includeOnlyTables cannot be combined with excludeTables or excludeSchemas"),
		Entry("includeOnlyTables with excludeSchemas", "cel-filter-tables-schemas",
			filters(&v1beta1.Filters{IncludeOnlyTables: []string{"public.t3"}, ExcludeSchemas: []string{"legacy"}}),
			"includeOnlyTables cannot be combined with excludeTables or excludeSchemas"),
		Entry("includeOnlySchemas with excludeSchemas", "cel-filter-schemas",
			filters(&v1beta1.Filters{IncludeOnlySchemas: []string{publicSchema}, ExcludeSchemas: []string{"scratch"}}),
			"includeOnlySchemas cannot be combined with excludeSchemas"),
		Entry("includeOnlyExtensions with excludeExtensions", "cel-filter-extensions",
			filters(&v1beta1.Filters{IncludeOnlyExtensions: []string{"citext"}, ExcludeExtensions: []string{"postgis"}}),
			"includeOnlyExtensions cannot be combined with excludeExtensions"),
		Entry("includeOnlyTables with the compatible exclusions", "cel-filter-ok",
			filters(&v1beta1.Filters{
				IncludeOnlyTables: []string{"public.t4"},
				ExcludeIndexes:    []string{"public.idx"},
				ExcludeTableData:  []string{"public.big"},
			}), ""),
		// slotName is interpolated into SQL (origin verification, publication
		// drop guard); the charset pattern is the injection barrier.
		Entry("slot name with a hyphen", "cel-slot-hyphen", slot("my-slot"), "should match"),
		Entry("slot name with uppercase", "cel-slot-upper", slot("MySlot"), "should match"),
		Entry("slot name with a quote", "cel-slot-quote", slot(`pg_'; drop table users;--`), "should match"),
		Entry("slot name at the 63-byte limit", "cel-slot-63", slot(strings.Repeat("a", 63)), ""),
		Entry("slot name over the 63-byte limit", "cel-slot-64", slot(strings.Repeat("a", 64)), "Too long"),
		Entry("skip entry outside the allowlist", "cel-skip-unknown",
			func(m *v1beta1.Migration) { m.Spec.Clone.Skip = []v1beta1.SkipOption{"everything"} },
			"supported values"),
		Entry("skip entries from the allowlist", "cel-skip-ok",
			func(m *v1beta1.Migration) {
				m.Spec.Clone.Skip = []v1beta1.SkipOption{"largeObjects", "analyze"}
			}, ""),
		Entry("unknown logical decoding plugin", "cel-plugin-unknown",
			func(m *v1beta1.Migration) {
				m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: "decoderbufs"}
			}, "supported values"),
		Entry("all databases with drop", "cel-all-drop", func(m *v1beta1.Migration) {
			m.Spec.Clone.AllDatabases = true
			m.Spec.Clone.DropIfExists = true
		}, "allDatabases cannot be combined with dropIfExists"),
		Entry("all databases with follow", "cel-all-follow", func(m *v1beta1.Migration) {
			m.Spec.Clone.AllDatabases = true
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
		}, "allDatabases cannot be combined with follow.enabled"),
		Entry("all databases with data verification", "cel-all-data", func(m *v1beta1.Migration) {
			m.Spec.Clone.AllDatabases = true
			m.Spec.Verification = &v1beta1.VerificationOptions{Data: true}
		}, "allDatabases cannot be combined with verification.data"),
		Entry("all databases alone", "cel-all-alone", func(m *v1beta1.Migration) {
			m.Spec.Clone.AllDatabases = true
		}, ""),
		Entry("all databases with schema verification", "cel-all-schema", func(m *v1beta1.Migration) {
			m.Spec.Clone.AllDatabases = true
			m.Spec.Verification = &v1beta1.VerificationOptions{Schema: true}
		}, ""),
		Entry("owner handover with noOwner", "cel-owner-ok", owner(testOwnerRole), ""),
		Entry("owner handover without noOwner", "cel-owner-keeps-owners",
			func(m *v1beta1.Migration) { m.Spec.Clone.OwnerAfterRestore = testOwnerRole },
			"ownerAfterRestore requires noOwner"),
		Entry("owner handover with all databases", "cel-owner-all", func(m *v1beta1.Migration) {
			m.Spec.Clone.NoOwner = true
			m.Spec.Clone.OwnerAfterRestore = testOwnerRole
			m.Spec.Clone.AllDatabases = true
		}, "cannot be combined with allDatabases"),
		// omitempty drops the key, so an empty value is an absent field.
		Entry("owner handover left empty", "cel-owner-empty", owner(""), ""),
		// Every sink quotes the role name (%I, :"list"), so the CRD admits any
		// quoted identifier except one the user already quoted (#294).
		Entry("owner name with hyphens", "cel-owner-hyphens", owner("app-db-owner-dev"), ""),
		Entry("owner name with one hyphen", "cel-owner-hyphen", owner("db-admin"), ""),
		Entry("owner name with a space", "cel-owner-space", owner("app owner"), ""),
		Entry("owner name with a leading digit", "cel-owner-digit", owner("1app"), ""),
		Entry("owner name quoted by the user", "cel-owner-quoted", owner(`"app-db-owner-dev"`), "should match"),
		Entry("owner name with a newline", "cel-owner-newline", owner("app\nowner"), "should match"),
		// NAMEDATALEN counts bytes: 32 characters, 64 bytes, passes MaxLength.
		Entry("owner name over 63 bytes", "cel-owner-bytes", owner(strings.Repeat("é", 32)), "limited to 63 bytes"),
		// The immutability rule references oldSelf, so create skips it.
		Entry("dry run", "cel-dry-run", func(m *v1beta1.Migration) { m.Spec.DryRun = true }, ""),
		Entry("rehearsal on a clone", "cel-rehearsal-clone", rehearse(nil, ""),
			"verification.rehearsal requires follow.enabled"),
		Entry("rehearsal with follow disabled", "cel-rehearsal-follow-off",
			rehearse(&v1beta1.FollowOptions{Enabled: false}, ""), "verification.rehearsal requires follow.enabled"),
		Entry("rehearsal with an Automatic cutover", "cel-rehearsal-automatic",
			rehearse(&v1beta1.FollowOptions{Enabled: true}, v1beta1.CutoverAutomatic), "verification.rehearsal requires cutover.mode Manual"),
		Entry("rehearsal with a Manual cutover", "cel-rehearsal-manual",
			rehearse(&v1beta1.FollowOptions{Enabled: true}, v1beta1.CutoverManual), ""),
		// The CRD default turns an unset mode into Manual.
		Entry("rehearsal with the default cutover", "cel-rehearsal-default",
			rehearse(&v1beta1.FollowOptions{Enabled: true}, ""), ""),
		Entry("Automatic cutover with rehearsal off", "cel-rehearsal-off-automatic", func(m *v1beta1.Migration) {
			rehearse(&v1beta1.FollowOptions{Enabled: true}, v1beta1.CutoverAutomatic)(m)
			m.Spec.Verification.Rehearsal = false
		}, ""),
		Entry("verification tableJobs at the maximum", "cel-verify-jobs-max", func(m *v1beta1.Migration) {
			m.Spec.Verification = &v1beta1.VerificationOptions{TableJobs: 64}
		}, ""),
		Entry("verification tableJobs above the maximum", "cel-verify-jobs-over", func(m *v1beta1.Migration) {
			m.Spec.Verification = &v1beta1.VerificationOptions{TableJobs: 65}
		}, "less than or equal to 64"),
		Entry("verification tableJobs below one", "cel-verify-jobs-negative", func(m *v1beta1.Migration) {
			m.Spec.Verification = &v1beta1.VerificationOptions{TableJobs: -1}
		}, "greater than or equal to 1"),
		Entry("foreign key step with skip and one stream", "cel-fk-skip", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, Jobs: 16, LockTimeout: "2s"}
		}, ""),
		Entry("foreign key step creating keys beside WAL workers", "cel-fk-create", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, WalWorkers: 4}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, CreateWhileStreaming: true}
		}, ""),
		Entry("foreign key step without follow", "cel-fk-nofollow", func(m *v1beta1.Migration) {
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		}, "requires follow.enabled"),
		Entry("foreign key step with nothing to validate", "cel-fk-noskip", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		}, "add foreignKeyValidation to clone.skip"),
		Entry("foreign key step beside WAL workers without creating", "cel-fk-nocreate", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, WalWorkers: 2}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		}, "set foreignKeys.createWhileStreaming"),
		Entry("createWhileStreaming with one stream", "cel-fk-create-one", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, CreateWhileStreaming: true}
		}, "createWhileStreaming requires"),
		Entry("foreign key step with failOnForeignKeyViolation", "cel-fk-failon", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			m.Spec.Clone.FailOnForeignKeyViolation = true
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		}, "cannot be combined with clone.failOnForeignKeyViolation"),
		Entry("foreign key step lockTimeout without unit", "cel-fk-lock", func(m *v1beta1.Migration) {
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true}
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, LockTimeout: "5"}
		}, "should match"),
	)

	// The field exists to be raised before the cutover, once the copy shows how
	// long the compare would take, so a running Migration must accept the change.
	It("lets verification.tableJobs change on an existing Migration", func() {
		m := validMigration("cel-verify-jobs-raise")
		m.Spec.Verification = &v1beta1.VerificationOptions{TableJobs: 4}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		m.Spec.Verification.TableJobs = 16
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
	})

	It("keeps a rehearsing Migration from switching to an Automatic cutover", func() {
		m := validMigration("cel-rehearsal-switch")
		rehearse(&v1beta1.FollowOptions{Enabled: true}, v1beta1.CutoverManual)(m)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		m.Spec.Cutover.Mode = v1beta1.CutoverAutomatic
		Expect(k8sClient.Update(ctx, m)).To(MatchError(ContainSubstring("verification.rehearsal requires cutover.mode Manual")))

		// Control: rehearsal off first, then the switch is admitted.
		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: m.Name, Namespace: testNS}, got)).To(Succeed())
		got.Spec.Verification.Rehearsal = false
		got.Spec.Cutover.Mode = v1beta1.CutoverAutomatic
		Expect(k8sClient.Update(ctx, got)).To(Succeed())
	})

	It("enforces the rehearsal rules on v1alpha1 too", func() {
		obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration("cel-rehearsal-alpha"))
		Expect(err).NotTo(HaveOccurred())
		u := &unstructured.Unstructured{Object: obj}
		u.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("Migration"))
		Expect(unstructured.SetNestedField(u.Object, true, "spec", "verification", "rehearsal")).To(Succeed())
		err = k8sClient.Create(ctx, u)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
		Expect(err).To(MatchError(ContainSubstring("verification.rehearsal requires follow.enabled")))
	})

	// The CRD defaults are what Materialize relies on for partial keys; a bare
	// secretRef keeps keys unset and the Go-side fallback covers it instead.
	It("persists secretRef defaults for endpoint and partial keys", func() {
		m := validMigration("cel-secretref-defaults")
		m.Spec.Source = v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "src-conn"}}
		m.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{
			Name: "src-admin",
			Keys: &v1beta1.ConnectionSecretKeys{Username: "root"},
		}
		m.Spec.Target = v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{
			Name: "tgt-conn",
			Keys: &v1beta1.ConnectionSecretKeys{Database: "custom"},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx,
			types.NamespacedName{Name: "cel-secretref-defaults", Namespace: testNS}, got)).To(Succeed())
		Expect(got.Spec.Source.SecretRef.Endpoint).To(Equal("internal"))
		Expect(got.Spec.Source.SecretRef.Keys).To(BeNil())
		// Tied to conn.DefaultKeys: the CRD defaults and the Go fallback for
		// an absent keys object must never drift apart.
		wantKeys := conn.DefaultKeys()
		wantKeys.Database = "custom"
		Expect(got.Spec.Target.SecretRef.Keys).To(Equal(&wantKeys))
		// superuserSecretRef is the same ConnectionSecret type and must default
		// identically.
		Expect(got.Spec.Source.SuperuserSecretRef.Endpoint).To(Equal("internal"))
		wantSuper := conn.DefaultKeys()
		wantSuper.Username = "root"
		Expect(got.Spec.Source.SuperuserSecretRef.Keys).To(Equal(&wantSuper))
	})

	It("enforces source/target/follow immutability while clone stays tunable", func() {
		const name = "cel-immutable"
		m := validMigration(name)
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, SlotName: "fixed_slot"}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		fresh := func() *v1beta1.Migration {
			got := &v1beta1.Migration{}
			ExpectWithOffset(1, k8sClient.Get(ctx,
				types.NamespacedName{Name: name, Namespace: testNS}, got)).To(Succeed())
			return got
		}

		changed := fresh()
		changed.Spec.Source.Host = "elsewhere.example.com"
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("source is immutable")))

		changed = fresh()
		changed.Spec.Target.Database = "other"
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring(
			"target is immutable except synchronousCommit")))

		changed = fresh()
		changed.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "late-admin"}
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("source is immutable")))

		changed = fresh()
		changed.Spec.Follow.SlotName = "other_slot"
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("follow is immutable")))

		changed = fresh()
		changed.Spec.Follow.Enabled = false
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("follow is immutable")))

		changed = fresh()
		changed.Spec.Follow.WalWorkers = 2
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("follow is immutable")))

		changed = fresh()
		changed.Spec.Follow.Mode = v1beta1.FollowModePerformance
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("follow is immutable")))

		// Control: clone tuning and the cutover trigger stay mutable.
		changed = fresh()
		changed.Spec.Clone.TableJobs = 8
		changed.Spec.Cutover.Approved = true
		Expect(k8sClient.Update(ctx, changed)).To(Succeed())
	})

	It("lets synchronousCommit alone change on the target and rejects it elsewhere", func() {
		const name = "cel-sync-commit"
		m := validMigration(name)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		for _, value := range []string{v1beta1.SynchronousCommitLocal, ""} {
			changed := &v1beta1.Migration{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, changed)).To(Succeed())
			changed.Spec.Target.SynchronousCommit = value
			Expect(k8sClient.Update(ctx, changed)).To(Succeed())
			Expect(changed.Spec.Target.SynchronousCommit).To(Equal(value))
		}

		src := validMigration("cel-sync-commit-source")
		src.Spec.Source.SynchronousCommit = v1beta1.SynchronousCommitLocal
		Expect(k8sClient.Create(ctx, src)).To(MatchError(ContainSubstring(
			"synchronousCommit applies to the target only")))

		uri := validMigration("cel-sync-commit-uri")
		uri.Spec.Target = v1beta1.PostgresConnection{
			URISecretRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: name + "-dsn"}, Key: "dsn-uri",
			},
			SynchronousCommit: v1beta1.SynchronousCommitLocal,
		}
		Expect(k8sClient.Create(ctx, uri)).To(MatchError(ContainSubstring(
			"synchronousCommit cannot be combined with uriSecretRef")))

		inline := validMigration("cel-sync-commit-inline")
		inline.Spec.Target.SynchronousCommit = v1beta1.SynchronousCommitLocal
		secret := validMigration("cel-sync-commit-secretref")
		secret.Spec.Target = v1beta1.PostgresConnection{
			SecretRef:         &v1beta1.ConnectionSecret{Name: name + "-conn"},
			SynchronousCommit: v1beta1.SynchronousCommitLocal,
		}
		for _, accepted := range []*v1beta1.Migration{inline, secret} {
			Expect(k8sClient.Create(ctx, accepted)).To(Succeed())
			Expect(k8sClient.Delete(ctx, accepted)).To(Succeed())
		}
	})

	It("pins ownerAfterRestore once the Migration exists", func() {
		const name = "cel-owner-immutable"
		m := validMigration(name)
		m.Spec.Clone.NoOwner = true
		m.Spec.Clone.OwnerAfterRestore = testOwnerRole
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		fresh := func() *v1beta1.Migration {
			got := &v1beta1.Migration{}
			ExpectWithOffset(1, k8sClient.Get(ctx,
				types.NamespacedName{Name: name, Namespace: testNS}, got)).To(Succeed())
			return got
		}

		changed := fresh()
		changed.Spec.Clone.OwnerAfterRestore = "other_owner"
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("ownerAfterRestore is immutable")))

		changed = fresh()
		changed.Spec.Clone.OwnerAfterRestore = ""
		Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring("ownerAfterRestore is immutable")))

		// Control: the rule pins one field, not the whole clone block.
		changed = fresh()
		changed.Spec.Clone.DropIfExists = true
		Expect(k8sClient.Update(ctx, changed)).To(Succeed())
	})

	It("rejects an ownerAfterRestore added after creation", func() {
		const name = "cel-owner-late"
		m := validMigration(name)
		m.Spec.Clone.NoOwner = true
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, got)).To(Succeed())
		got.Spec.Clone.OwnerAfterRestore = testOwnerRole
		Expect(k8sClient.Update(ctx, got)).To(MatchError(ContainSubstring("ownerAfterRestore is immutable")))
	})

	It("pins dryRun in both directions", func() {
		for _, created := range []bool{true, false} {
			name := fmt.Sprintf("cel-dry-run-%t", created)
			m := validMigration(name)
			m.Spec.DryRun = created
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

			fresh := func() *v1beta1.Migration {
				got := &v1beta1.Migration{}
				ExpectWithOffset(1, k8sClient.Get(ctx,
					types.NamespacedName{Name: name, Namespace: testNS}, got)).To(Succeed())
				return got
			}

			changed := fresh()
			changed.Spec.DryRun = !created
			Expect(k8sClient.Update(ctx, changed)).To(MatchError(ContainSubstring(
				"dryRun is immutable: create a separate Migration for the real run")))

			// Control: the rule pins one field, not the whole spec.
			changed = fresh()
			changed.Spec.Suspend = true
			Expect(k8sClient.Update(ctx, changed)).To(Succeed())
		}
	})

	// Unstructured, because a typed client always sends clone: {}, while a
	// manifest can leave spec.clone out on either side of an update.
	allDatabasesEntries := func(gv schema.GroupVersion) []TableEntry {
		on := map[string]any{"allDatabases": true}
		off := map[string]any{"allDatabases": false}
		entry := func(desc, name string, created, updated map[string]any, wantErr bool) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-alldb-"+name+"-"+gv.Version, created, updated, wantErr)
		}
		return []TableEntry{
			entry("false to true", "on", off, on, true),
			entry("true to false", "off", on, off, true),
			entry("no clone to true", "add", nil, on, true),
			entry("true to no clone", "drop", on, nil, true),
			entry("true kept", "keep-on", on, on, false),
			entry("false kept", "keep-off", off, off, false),
			entry("no clone kept", "keep-none", nil, nil, false),
			entry("no clone written back as {}", "typed", nil, map[string]any{}, false),
		}
	}
	DescribeTable("pins allDatabases",
		func(gv schema.GroupVersion, name string, created, updated map[string]any, wantErr bool) {
			// A nil clone leaves spec.clone out.
			setClone := func(u *unstructured.Unstructured, clone map[string]any) {
				unstructured.RemoveNestedField(u.Object, "spec", "clone")
				if clone != nil {
					ExpectWithOffset(1, unstructured.SetNestedMap(u.Object, clone, "spec", "clone")).To(Succeed())
				}
			}
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration(name))
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			setClone(u, created)
			Expect(k8sClient.Create(ctx, u)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })

			// suspend changes too, so an accepted case is a real update that
			// leaves allDatabases alone.
			setClone(u, updated)
			Expect(unstructured.SetNestedField(u.Object, true, "spec", "suspend")).To(Succeed())
			err = k8sClient.Update(ctx, u)
			if !wantErr {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring("allDatabases is immutable: create a separate Migration")))
		},
		allDatabasesEntries(v1beta1.GroupVersion),
		allDatabasesEntries(v1alpha1.GroupVersion),
	)

	// Unstructured, so one table covers both served versions; the maps hold
	// JSON types (int64, []any) because SetNestedMap deep-copies them.
	walWorkersEntries := func(gv schema.GroupVersion) []TableEntry {
		tables := func(names ...string) []any {
			out := make([]any, len(names))
			for i, n := range names {
				out[i] = n
			}
			return out
		}
		follow := func(extra map[string]any) map[string]any {
			f := map[string]any{"enabled": true}
			maps.Copy(f, extra)
			return f
		}
		ww := func(n int64, extra map[string]any) map[string]any {
			f := follow(extra)
			f["walWorkers"] = n
			return f
		}
		hot := func(names ...string) map[string]any { return map[string]any{"highTrafficTables": tables(names...)} }
		slotLen := func(n int) map[string]any { return map[string]any{"slotName": strings.Repeat("a", n)} }
		const r1 = "walWorkers above 1 requires follow.enabled, plugin pgoutput, no publication, and no unloggedTables or insertOnlyTables"
		const r2 = "walWorkers above 1 requires a slotName of at most 51 characters"
		const r3 = "highTrafficTables requires walWorkers above 1 and at most walWorkers entries"
		slotNamed := func(name string) map[string]any { return map[string]any{"slotName": name} }
		entry := func(desc, name string, spec map[string]any, wantErr string) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-ww-"+name+"-"+gv.Version, spec, wantErr)
		}
		return []TableEntry{
			entry("two workers", "two", ww(2, nil), ""),
			entry("sixteen workers", "max", ww(16, nil), ""),
			entry("zero workers", "zero", ww(0, nil), "should be greater than or equal to 1"),
			entry("seventeen workers", "over", ww(17, nil), "should be less than or equal to 16"),
			entry("workers with follow disabled", "disabled", ww(2, map[string]any{"enabled": false}), r1),
			entry("workers with wal2json", "wal2json", ww(2, map[string]any{"plugin": v1beta1.PluginWal2json}), r1),
			entry("workers with explicit pgoutput", "pgoutput", ww(2, map[string]any{"plugin": v1beta1.PluginPGOutput}), ""),
			entry("workers with a publication", "pub", ww(2, map[string]any{"publication": "foreign"}), r1),
			entry("workers with unloggedTables", "unlogged", ww(2, map[string]any{
				"unloggedTables": []any{map[string]any{"table": "app.cache", "mode": v1beta1.UnloggedSchemaOnly}},
			}), r1),
			entry("workers with insertOnlyTables", "insert-only", ww(2, map[string]any{
				"insertOnlyTables": tables("app.events"),
			}), r1),
			// Control: the partial table policies stay legal on the single stream.
			entry("one worker with insertOnlyTables", "one-insert-only", ww(1, map[string]any{
				"insertOnlyTables": tables("app.events"),
			}), ""),
			entry("workers with a 52-character slot", "slot-52", ww(2, slotLen(52)), r2),
			entry("workers with a 51-character slot", "slot-51", ww(2, slotLen(51)), ""),
			entry("one worker with a 52-character slot", "one-slot-52", ww(1, slotLen(52)), ""),
			entry("high-traffic tables without workers", "hot-unset",
				follow(hot("app.events")), r3),
			entry("high-traffic tables with one worker", "hot-one", ww(1, hot("app.events")), r3),
			entry("more high-traffic tables than workers", "hot-over",
				ww(2, hot("app.a", "app.b", "app.c")), r3),
			entry("as many high-traffic tables as workers", "hot-ok",
				ww(2, hot("app.a", "app.b")), ""),
			entry("uppercase high-traffic table", "hot-upper", ww(2, hot("app.Events")), "should match"),
			entry("high-traffic table without schema", "hot-bare", ww(2, hot("events")), "should match"),
			entry("duplicate high-traffic tables", "hot-dup",
				ww(2, hot("app.a", "app.a")), "Duplicate value"),
			// The worker suffix rule holds whatever walWorkers is, so a sweep never matches another base slot.
			entry("single-stream slot ending in _w1", "w1-unset", follow(slotNamed("foo_w1")), reservedSlotSuffix),
			entry("single-stream slot ending in _t12", "t12-unset", follow(slotNamed("foo_t12")), reservedSlotSuffix),
			entry("workers with a slot ending in _w1", "w1-two", ww(2, slotNamed("foo_w1")), reservedSlotSuffix),
			entry("workers with a slot ending in _t12", "t12-two", ww(2, slotNamed("foo_t12")), reservedSlotSuffix),
			entry("workers with a slot ending in _w", "w-bare", ww(2, slotNamed("foo_w")), ""),
			entry("workers with a slot ending in _wx", "wx", ww(2, slotNamed("foo_wx")), ""),
			entry("workers with a slot ending in _w1x", "w1x", ww(2, slotNamed("foo_w1x")), ""),
			entry("workers with slot w1", "w1-only", ww(2, slotNamed("w1")), ""),
		}
	}
	admitFollow := func(gv schema.GroupVersion, name string, follow map[string]any, wantErr string) {
		GinkgoHelper()
		obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration(name))
		Expect(err).NotTo(HaveOccurred())
		u := &unstructured.Unstructured{Object: obj}
		u.SetGroupVersionKind(gv.WithKind("Migration"))
		Expect(unstructured.SetNestedMap(u.Object, follow, "spec", "follow")).To(Succeed())
		err = k8sClient.Create(ctx, u)
		if wantErr == "" {
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Delete(ctx, u)).To(Succeed())
			return
		}
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
		Expect(err).To(MatchError(ContainSubstring(wantErr)))
	}
	DescribeTable("walWorkers and highTrafficTables rules", admitFollow,
		walWorkersEntries(v1beta1.GroupVersion),
		walWorkersEntries(v1alpha1.GroupVersion),
	)

	const m1 = "mode performance requires follow.enabled, plugin pgoutput, no publication, and no unloggedTables or highTrafficTables"
	const m2 = "mode performance requires walWorkers unset or 1; use mode sqlite for more than one WAL worker"
	followModeEntries := func(gv schema.GroupVersion) []TableEntry {
		const insertOnlyWorkers = "walWorkers above 1 requires follow.enabled, plugin pgoutput, no publication, and no unloggedTables or insertOnlyTables"
		const perf, sqlite = v1beta1.FollowModePerformance, v1beta1.FollowModeSQLite
		type fo = v1beta1.FollowOptions
		hot, audit := []string{"app.a", "app.b"}, []string{"app.journal"}
		unlogged := []v1beta1.UnloggedTable{{Table: "app.scratch", Mode: v1beta1.UnloggedSchemaOnly}}
		entry := func(desc, name string, f fo, wantErr string) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-fm-"+name+"-"+gv.Version, f, wantErr)
		}
		return []TableEntry{
			entry("mode unset", "unset", fo{Enabled: true}, ""),
			entry("sqlite", "sqlite", fo{Enabled: true, Mode: sqlite}, ""),
			entry("performance", "perf", fo{Enabled: true, Mode: perf}, ""),
			entry("performance with explicit pgoutput", "perf-pgoutput", fo{Enabled: true, Mode: perf, Plugin: v1beta1.PluginPGOutput}, ""),
			entry("performance with one worker", "perf-one", fo{Enabled: true, Mode: perf, WalWorkers: 1}, ""),
			entry("performance with insertOnlyTables", "perf-insert-only", fo{Enabled: true, Mode: perf, InsertOnlyTables: audit}, ""),
			entry("performance with a slotName", "perf-slot", fo{Enabled: true, Mode: perf, SlotName: "perf_slot"}, ""),
			entry("sqlite with eight workers and high-traffic tables", "sqlite-hot",
				fo{Enabled: true, Mode: sqlite, WalWorkers: 8, HighTrafficTables: hot}, ""),
			entry("mode unset with eight workers and high-traffic tables", "unset-hot",
				fo{Enabled: true, WalWorkers: 8, HighTrafficTables: hot}, ""),
			entry("sqlite with wal2json", "sqlite-wal2json", fo{Enabled: true, Mode: sqlite, Plugin: v1beta1.PluginWal2json}, ""),
			entry("sqlite with a publication", "sqlite-pub", fo{Enabled: true, Mode: sqlite, Publication: "external_pub"}, ""),
			entry("unknown mode", "fast", fo{Enabled: true, Mode: "fast"}, "Unsupported value"),
			entry("performance with follow disabled", "perf-disabled", fo{Mode: perf}, m1),
			entry("performance with wal2json", "perf-wal2json", fo{Enabled: true, Mode: perf, Plugin: v1beta1.PluginWal2json}, m1),
			entry("performance with test_decoding", "perf-test-decoding", fo{Enabled: true, Mode: perf, Plugin: "test_decoding"}, m1),
			entry("performance with a publication", "perf-pub", fo{Enabled: true, Mode: perf, Publication: "external_pub"}, m1),
			entry("performance with unloggedTables", "perf-unlogged", fo{Enabled: true, Mode: perf, UnloggedTables: unlogged}, m1),
			// The error also holds m2.
			entry("performance with two workers and a high-traffic table", "perf-hot",
				fo{Enabled: true, Mode: perf, WalWorkers: 2, HighTrafficTables: hot[:1]}, m1),
			entry("performance with two workers", "perf-two", fo{Enabled: true, Mode: perf, WalWorkers: 2}, m2),
			entry("performance with sixteen workers", "perf-max", fo{Enabled: true, Mode: perf, WalWorkers: 16}, m2),
			// The error also holds m2.
			entry("performance with two workers and insertOnlyTables", "perf-two-insert-only",
				fo{Enabled: true, Mode: perf, WalWorkers: 2, InsertOnlyTables: audit}, insertOnlyWorkers),
		}
	}
	// Typed options, sent as unstructured objects of each served version.
	DescribeTable("follow.mode rules",
		func(gv schema.GroupVersion, name string, f v1beta1.FollowOptions, wantErr string) {
			follow, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&f)
			Expect(err).NotTo(HaveOccurred())
			admitFollow(gv, name, follow, wantErr)
		},
		followModeEntries(v1beta1.GroupVersion),
		followModeEntries(v1alpha1.GroupVersion),
	)

	const h1 = "holdSnapshot requires follow.enabled, no publication, walWorkers unset or 1, and no unloggedTables or insertOnlyTables"
	const h2 = "follow.holdSnapshot cannot be combined with table or schema filters"
	holdSnapshotEntries := func(gv schema.GroupVersion) []TableEntry {
		type fo = v1beta1.FollowOptions
		type fl = v1beta1.Filters
		entry := func(desc, name string, f fo, filters *fl, wantErr string) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-hs-"+name+"-"+gv.Version, f, filters, wantErr)
		}
		return []TableEntry{
			entry("a live migration", "live", fo{Enabled: true, HoldSnapshot: true}, nil, ""),
			entry("performance mode", "perf", fo{Enabled: true, Mode: v1beta1.FollowModePerformance, HoldSnapshot: true}, nil, ""),
			entry("extension filters", "ext", fo{Enabled: true, HoldSnapshot: true}, &fl{ExcludeExtensions: []string{"hypopg"}}, ""),
			entry("table filters without holdSnapshot", "no-hold", fo{Enabled: true}, &fl{ExcludeTables: []string{heldTable}}, ""),
			entry("follow disabled", "disabled", fo{HoldSnapshot: true}, nil, h1),
			entry("a publication", "pub", fo{Enabled: true, HoldSnapshot: true, Publication: "held_pub"}, nil, h1),
			entry("two WAL workers", "two", fo{Enabled: true, HoldSnapshot: true, WalWorkers: 2}, nil, h1),
			entry("table filters", "tables", fo{Enabled: true, HoldSnapshot: true}, &fl{ExcludeTables: []string{heldTable}}, h2),
			entry("schema filters", "schemas", fo{Enabled: true, HoldSnapshot: true}, &fl{IncludeOnlySchemas: []string{publicSchema}}, h2),
		}
	}
	// The filter rule spans spec.clone and spec.follow, so the whole spec goes through admission.
	DescribeTable("follow.holdSnapshot rules",
		func(gv schema.GroupVersion, name string, f v1beta1.FollowOptions, filters *v1beta1.Filters, wantErr string) {
			m := validMigration(name)
			m.Spec.Follow = &f
			m.Spec.Clone.Filters = filters
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(m)
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			err = k8sClient.Create(ctx, u)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, u)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		holdSnapshotEntries(v1beta1.GroupVersion),
		holdSnapshotEntries(v1alpha1.GroupVersion),
	)

	walWorkersAllDatabasesEntries := func(gv schema.GroupVersion) []TableEntry {
		entry := func(desc, name string, workers int32, wantErr bool) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-ww-alldb-"+name+"-"+gv.Version, workers, wantErr)
		}
		return []TableEntry{
			entry("two workers", "two", 2, true),
			entry("one worker", "one", 1, false),
		}
	}
	DescribeTable("walWorkers with allDatabases",
		func(gv schema.GroupVersion, name string, workers int32, wantErr bool) {
			m := validMigration(name)
			m.Spec.Clone.AllDatabases = true
			// Follow stays disabled with one worker, which allDatabases needs.
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: workers > 1, WalWorkers: workers}
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(m)
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			err = k8sClient.Create(ctx, u)
			if !wantErr {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, u)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring("follow.walWorkers above 1 cannot be combined with clone.allDatabases")))
		},
		walWorkersAllDatabasesEntries(v1beta1.GroupVersion),
		walWorkersAllDatabasesEntries(v1alpha1.GroupVersion),
	)

	followModeSpecEntries := func(gv schema.GroupVersion) []TableEntry {
		entry := func(desc, name, mode string, engine v1beta1.MigrationEngine, allDatabases, follow bool, wantErr string) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-fm-spec-"+name+"-"+gv.Version, mode, engine, allDatabases, follow, wantErr)
		}
		const perf, sqlite = v1beta1.FollowModePerformance, v1beta1.FollowModeSQLite
		return []TableEntry{
			entry("performance with rpgmigrate", "perf-rpg", perf, v1beta1.MigrationEngineRPGMigrate, false, true,
				"follow.mode performance requires engine pgcopydb"),
			entry("performance with pgcopydb", "perf-pgcopydb", perf, v1beta1.MigrationEnginePGCopyDB, false, true, ""),
			entry("performance with the engine unset", "perf-unset", perf, "", false, true, ""),
			// Admitted as today: the controller fails it with UnsupportedEngine.
			entry("sqlite with rpgmigrate", "sqlite-rpg", sqlite, v1beta1.MigrationEngineRPGMigrate, false, true, ""),
			entry("performance with allDatabases", "perf-alldb", perf, "", true, true,
				"allDatabases cannot be combined with follow.enabled"),
			entry("performance with allDatabases and follow disabled", "perf-alldb-off", perf, "", true, false, m1),
		}
	}
	DescribeTable("follow.mode rules on the spec",
		func(gv schema.GroupVersion, name, mode string, engine v1beta1.MigrationEngine, allDatabases, follow bool, wantErr string) {
			m := validMigration(name)
			m.Spec.Engine = engine
			m.Spec.Clone.AllDatabases = allDatabases
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: follow, Mode: mode}
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(m)
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			err = k8sClient.Create(ctx, u)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, u)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		followModeSpecEntries(v1beta1.GroupVersion),
		followModeSpecEntries(v1alpha1.GroupVersion),
	)

	// spec.follow is immutable, so without CRD validation ratcheting a Migration
	// stored before the suffix rule could never change again, not even to approve cutover.
	// Serial: it edits the shared CRD, which would break specs that run in parallel.
	It("ratchets the slotName suffix rule for a Migration stored before it", Serial, func() {
		crdKey := types.NamespacedName{Name: "migrations.pgcopydb-operator.io"}
		getCRD := func() *unstructured.Unstructured {
			crd := &unstructured.Unstructured{}
			crd.SetGroupVersionKind(schema.GroupVersionKind{
				Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition",
			})
			ExpectWithOffset(1, k8sClient.Get(ctx, crdKey, crd)).To(Succeed())
			return crd
		}
		// Retried, as the apiserver also writes the CRD status.
		putSpec := func(spec any) {
			Eventually(func() error {
				latest := getCRD()
				latest.Object["spec"] = runtime.DeepCopyJSONValue(spec)
				return k8sClient.Update(ctx, latest)
			}).WithTimeout(30 * time.Second).Should(Succeed())
		}
		crd := getCRD()
		original := runtime.DeepCopyJSONValue(crd.Object["spec"])
		DeferCleanup(func() { putSpec(original) })

		versions, _, err := unstructured.NestedSlice(crd.Object, "spec", "versions")
		Expect(err).NotTo(HaveOccurred())
		dropped := 0
		for _, v := range versions {
			path := []string{"schema", "openAPIV3Schema", "properties", "spec", "properties", "follow", "x-kubernetes-validations"}
			rules, _, err := unstructured.NestedSlice(v.(map[string]any), path...)
			Expect(err).NotTo(HaveOccurred())
			kept := []any{}
			for _, r := range rules {
				if strings.Contains(r.(map[string]any)["rule"].(string), "self.slotName.matches") {
					dropped++
					continue
				}
				kept = append(kept, r)
			}
			Expect(unstructured.SetNestedSlice(v.(map[string]any), kept, path...)).To(Succeed())
		}
		Expect(dropped).To(Equal(len(versions)), "every served version must carry the rule")
		Expect(unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions")).To(Succeed())
		putSpec(crd.Object["spec"])

		m := validMigration("cel-ratchet-suffix")
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, SlotName: "orders_w1"}
		Eventually(func() error { return k8sClient.Create(ctx, m.DeepCopy()) }).
			WithTimeout(30 * time.Second).Should(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		putSpec(original)
		probe := validMigration("cel-ratchet-probe")
		probe.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, SlotName: "orders_w2"}
		Eventually(func(g Gomega) {
			err := k8sClient.Create(ctx, probe.DeepCopy())
			if err == nil {
				_ = k8sClient.Delete(ctx, probe)
			}
			g.Expect(err).To(MatchError(ContainSubstring(reservedSlotSuffix)))
		}).WithTimeout(30 * time.Second).Should(Succeed())

		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		got.Spec.Cutover.Approved = true
		Expect(k8sClient.Update(ctx, got)).To(Succeed())
	})

	// The rule sits on MigrationSpec, not CloneOptions: a transition rule on
	// clone is skipped when either side of the update leaves spec.clone out.
	deferIndexesEntries := func(gv schema.GroupVersion) []TableEntry {
		on := map[string]any{"deferIndexes": true}
		off := map[string]any{"deferIndexes": false}
		entry := func(desc, name string, created, updated map[string]any, wantErr bool) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-defer-"+name+"-"+gv.Version, created, updated, wantErr)
		}
		return []TableEntry{
			entry("false to true", "on", off, on, true),
			entry("true to false", "off", on, off, true),
			entry("no clone to true", "add", nil, on, true),
			entry("true to no clone", "drop", on, nil, true),
			entry("true kept", "keep-on", on, on, false),
			entry("false kept", "keep-off", off, off, false),
			entry("no clone kept", "keep-none", nil, nil, false),
			entry("no clone written back as {}", "typed", nil, map[string]any{}, false),
		}
	}
	DescribeTable("pins clone.deferIndexes",
		func(gv schema.GroupVersion, name string, created, updated map[string]any, wantErr bool) {
			// A nil clone leaves spec.clone out.
			setClone := func(u *unstructured.Unstructured, clone map[string]any) {
				unstructured.RemoveNestedField(u.Object, "spec", "clone")
				if clone != nil {
					ExpectWithOffset(1, unstructured.SetNestedMap(u.Object, clone, "spec", "clone")).To(Succeed())
				}
			}
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration(name))
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			setClone(u, created)
			Expect(k8sClient.Create(ctx, u)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })

			// The "no clone" entries must store no spec.clone: a defaulted one would
			// make them clone-to-clone updates, which a rule on CloneOptions catches too.
			if created == nil {
				stored := &unstructured.Unstructured{}
				stored.SetGroupVersionKind(gv.WithKind("Migration"))
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, stored)).To(Succeed())
				_, found, err := unstructured.NestedFieldNoCopy(stored.Object, "spec", "clone")
				Expect(err).NotTo(HaveOccurred())
				Expect(found).To(BeFalse(), "stored spec: %v", stored.Object["spec"])
			}

			// suspend changes too, so an accepted case is a real update that
			// leaves deferIndexes alone.
			setClone(u, updated)
			Expect(unstructured.SetNestedField(u.Object, true, "spec", "suspend")).To(Succeed())
			err = k8sClient.Update(ctx, u)
			if !wantErr {
				Expect(err).NotTo(HaveOccurred())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring("clone.deferIndexes is immutable: create a separate Migration")))
		},
		deferIndexesEntries(v1beta1.GroupVersion),
		deferIndexesEntries(v1alpha1.GroupVersion),
	)

	// The two fields ask for opposite things, and the one that loses is the
	// strict one: in skip mode the scan it reacts to never runs, so a run over
	// violating rows would succeed. Unstructured again, so one table covers
	// both served versions.
	fkSkipStrictEntries := func(gv schema.GroupVersion) []TableEntry {
		const (
			entryName   = "foreignKeyValidation"
			strictField = "failOnForeignKeyViolation"
			otherSkip   = "vacuum"
			skipField   = "skip"
		)
		entry := func(desc, name string, clone map[string]any, wantErr bool) TableEntry {
			return Entry(gv.Version+": "+desc, gv, "cel-fkskip-"+name+"-"+gv.Version, clone, wantErr)
		}
		return []TableEntry{
			entry("the entry with the strict field", "both", map[string]any{
				skipField: []any{entryName}, strictField: true,
			}, true),
			entry("the entry beside other skips and the strict field", "both-many", map[string]any{
				skipField: []any{otherSkip, entryName}, strictField: true,
			}, true),
			entry("the entry alone", "skip-only", map[string]any{skipField: []any{entryName}}, false),
			entry("the strict field alone", "strict-only", map[string]any{
				strictField: true,
			}, false),
			// false is the default and omitempty drops it, but a manifest can
			// write it out, and then the rule must still accept the entry.
			entry("the entry with the strict field off", "strict-off", map[string]any{
				skipField: []any{entryName}, strictField: false,
			}, false),
			entry("another skip with the strict field", "other-skip", map[string]any{
				skipField: []any{otherSkip}, strictField: true,
			}, false),
			entry("neither", "none", map[string]any{}, false),
		}
	}
	DescribeTable("refuses the foreignKeyValidation skip beside failOnForeignKeyViolation",
		func(gv schema.GroupVersion, name string, clone map[string]any, wantErr bool) {
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration(name))
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			unstructured.RemoveNestedField(u.Object, "spec", "clone")
			Expect(unstructured.SetNestedMap(u.Object, clone, "spec", "clone")).To(Succeed())

			err = k8sClient.Create(ctx, u)
			if !wantErr {
				Expect(err).NotTo(HaveOccurred())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			// The message must carry the reason, not only the incompatibility:
			// it is the only thing the user sees.
			Expect(err).To(MatchError(ContainSubstring(
				"failOnForeignKeyViolation cannot be combined with the foreignKeyValidation skip entry:" +
					" the entry refuses the scan that finds a violated foreign key")))
		},
		fkSkipStrictEntries(v1beta1.GroupVersion),
		fkSkipStrictEntries(v1alpha1.GroupVersion),
	)
})

// oldProxyShapeEntries are the fields and the list form that the typed volumes
// replaced, and one control that the new shape passes the same request.
func oldProxyShapeEntries(gv schema.GroupVersion) []TableEntry {
	role := func(r string) func(string) *v1beta1.Migration {
		return func(name string) *v1beta1.Migration { return validProxyMigration(name, r) }
	}
	sender, receiver := role(v1beta1.ProxyRoleSender), role(v1beta1.ProxyRoleReceiver)
	// set puts a JSON value at a key of spec.proxy.manual.
	set := func(key, value string) func(map[string]any) {
		return func(manual map[string]any) {
			var parsed any
			ExpectWithOffset(1, json.Unmarshal([]byte(value), &parsed)).To(Succeed())
			manual[key] = parsed
		}
	}
	entry := func(name string, base func(string) *v1beta1.Migration, change func(map[string]any), wantErr string) TableEntry {
		return Entry(gv.Version+": "+name, gv, strings.ReplaceAll(name, " ", "-"), base, change, wantErr)
	}
	const (
		oldVolumes   = `[{"name": "pgdata", "claimName": "c"}]`
		namedVolumes = `{"pgdata": {"name": "pgdata", "claimName": "c", "directory": "d"}}`
	)
	return []TableEntry{
		entry("the new shape", sender, func(map[string]any) {}, ""),
		entry("volumes as a list", sender, set("volumes", oldVolumes), "spec.proxy.manual.volumes"),
		entry("instance volumes as a list", receiver,
			set("instances", `[{"name": "a", "volumes": `+oldVolumes+`}]`), "spec.proxy.manual.instances[0].volumes"),
		entry("only", sender, set("only", `["pgwal:*.history"]`), `unknown field "spec.proxy.manual.only"`),
		entry("hold", sender, set("hold", `["pgdata:PG_VERSION"]`), `unknown field "spec.proxy.manual.hold"`),
		entry("a volume name", sender, set("volumes", namedVolumes), `unknown field "spec.proxy.manual.volumes.pgdata.name"`),
		entry("a volume name on an instance", receiver,
			set("instances", `[{"name": "a", "volumes": `+namedVolumes+`}]`),
			`unknown field "spec.proxy.manual.instances[0].volumes.pgdata.name"`),
	}
}

// validProxyMigration is a proxy-mode Migration that admission accepts for the
// role. Sender and receiver use platform manual.
func validProxyMigration(name, role string) *v1beta1.Migration {
	proxy := &v1beta1.ProxySpec{
		Role:    role,
		Session: v1beta1.ProxySession{ID: "move-01", SecretRef: v1beta1.ProxyLocalRef{Name: "proxy-move-01"}},
	}
	pgdata := func(claim string) v1beta1.ProxyVolumes {
		return v1beta1.ProxyVolumes{PGData: v1beta1.ProxyVolume{ClaimName: claim, Directory: testProxyDataDir}}
	}
	switch role {
	case v1beta1.ProxyRoleRelay:
		proxy.Peers = &v1beta1.ProxyPeers{
			Sender:   v1beta1.ProxyPeer{Mode: v1beta1.ProxyLinkDial, Address: "source.example:5432"},
			Receiver: v1beta1.ProxyPeer{Mode: v1beta1.ProxyLinkListen},
		}
	case v1beta1.ProxyRoleSender:
		proxy.Platform = v1beta1.ProxyPlatformManual
		proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkListen}
		proxy.Manual = &v1beta1.ProxyManual{Volumes: ptr.To(pgdata(testProxySourceClaim))}
	case v1beta1.ProxyRoleReceiver:
		proxy.Platform = v1beta1.ProxyPlatformManual
		proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkDial, Address: "relay.example:5432"}
		proxy.Manual = &v1beta1.ProxyManual{
			Instances: []v1beta1.ProxyInstance{{Name: "a", Volumes: pgdata("dst-a-data")}},
		}
	}
	return &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS},
		Spec:       v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{Mode: v1beta1.CloneModeProxy}, Proxy: proxy},
	}
}

// The proxy rules through the envtest apiserver, with the typed client: it
// proves that a typed proxy Migration leaves source and target out.
var _ = Describe("Migration CRD validation in proxy mode", func() {
	ctx := context.Background()

	const (
		forbids       = "clone.mode proxy forbids source, target, follow and verification"
		endpoints     = "source and target are required unless clone.mode is proxy"
		relayShape    = "role relay requires peers and forbids platform, clusterRef, link and manual"
		peerShape     = "roles sender and receiver require platform and link and forbid peers"
		manualShape   = "platform manual requires manual, with volumes for a sender and instances for a receiver"
		overlap       = "pgdata and pgwal must not name the same directory of one claim, or one inside the other"
		strict        = client.FieldValidation("Strict")
		modeImmutable = "clone.mode is immutable: create a separate Migration"
	)
	role := func(r string) func(string) *v1beta1.Migration {
		return func(name string) *v1beta1.Migration { return validProxyMigration(name, r) }
	}
	relay, sender, receiver := role(v1beta1.ProxyRoleRelay), role(v1beta1.ProxyRoleSender), role(v1beta1.ProxyRoleReceiver)
	// managed moves a sender or receiver to a platform that an operator manages.
	managed := func(base func(string) *v1beta1.Migration, platform string) func(string) *v1beta1.Migration {
		return func(name string) *v1beta1.Migration {
			m := base(name)
			m.Spec.Proxy.Platform, m.Spec.Proxy.Manual = platform, nil
			m.Spec.Proxy.ClusterRef = &v1beta1.ProxyLocalRef{Name: "db"}
			return m
		}
	}
	endpoint := v1beta1.PostgresConnection{Host: "db.example.com", Username: "migrator"}
	peers := relay("").Spec.Proxy.Peers

	DescribeTable("create-time rules",
		func(name string, base func(string) *v1beta1.Migration, mutate func(*v1beta1.Migration), wantErr string) {
			m := base("proxy-" + name)
			if mutate != nil {
				mutate(m)
			}
			err := k8sClient.Create(ctx, m)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		Entry("relay", "relay", relay, nil, ""),
		Entry("sender on platform manual", "sender", sender, nil, ""),
		Entry("receiver on platform manual", "receiver", receiver, nil, ""),
		Entry("sender on a managed platform with takeover", "sender-managed", managed(sender, v1beta1.ProxyPlatformCrunchyPGO),
			func(m *v1beta1.Migration) {
				m.Spec.Proxy.Link.Takeover = &v1beta1.ProxyTakeover{Service: "db-ha"}
			}, ""),
		Entry("receiver with every optional block", "receiver-full", managed(receiver, v1beta1.ProxyPlatformPerconaPG),
			func(m *v1beta1.Migration) {
				chunk := resource.MustParse("64Mi")
				p := m.Spec.Proxy
				p.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkListen, Service: &v1beta1.ProxyLinkService{
					Type: corev1.ServiceTypeLoadBalancer, Annotations: map[string]string{"a": "b"},
					LoadBalancerSourceRanges: []string{"192.0.2.0/24"},
				}}
				p.Transfer = v1beta1.ProxyTransfer{Channels: 64, ChunkSize: &chunk}
				p.Approvals = v1beta1.ProxyApprovals{StopTarget: "t1", DataLoss: "t2"}
				p.PostCopy = v1beta1.ProxyPostCopy{RecreateStanza: true, FullBackup: true}
				p.PeerFacts = map[string]string{"systemIdentifier": "1"}
			}, ""),
		Entry("pgcopydb with its mode named", "named", validMigration,
			func(m *v1beta1.Migration) { m.Spec.Clone.Mode = v1beta1.CloneModePGCopyDB }, ""),

		Entry("unknown clone.mode", "mode-unknown", validMigration,
			func(m *v1beta1.Migration) { m.Spec.Clone.Mode = "physical" }, "Unsupported value"),
		Entry("pgcopydb without source", "no-source", validMigration,
			func(m *v1beta1.Migration) { m.Spec.Source = v1beta1.PostgresConnection{} }, endpoints),
		Entry("pgcopydb without target", "no-target", validMigration,
			func(m *v1beta1.Migration) { m.Spec.Target = v1beta1.PostgresConnection{} }, endpoints),
		Entry("pgcopydb with a proxy block", "block-only", validMigration,
			func(m *v1beta1.Migration) { m.Spec.Proxy = relay("").Spec.Proxy }, "spec.proxy requires clone.mode proxy"),
		Entry("proxy without its block", "no-block", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy = nil }, "clone.mode proxy requires spec.proxy"),
		Entry("proxy with source", "source", relay, func(m *v1beta1.Migration) { m.Spec.Source = endpoint }, forbids),
		Entry("proxy with target", "target", relay, func(m *v1beta1.Migration) { m.Spec.Target = endpoint }, forbids),
		Entry("proxy with follow", "follow", relay,
			func(m *v1beta1.Migration) { m.Spec.Follow = &v1beta1.FollowOptions{} }, forbids),
		Entry("proxy with verification", "verification", relay,
			func(m *v1beta1.Migration) { m.Spec.Verification = &v1beta1.VerificationOptions{} }, forbids),

		Entry("relay without peers", "relay-no-peers", relay, func(m *v1beta1.Migration) { m.Spec.Proxy.Peers = nil }, relayShape),
		Entry("relay with platform", "relay-platform", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Platform = v1beta1.ProxyPlatformCrunchyPGO }, relayShape),
		Entry("relay with clusterRef", "relay-cluster", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.ClusterRef = &v1beta1.ProxyLocalRef{Name: "db"} }, relayShape),
		Entry("relay with link", "relay-link", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkListen} }, relayShape),
		Entry("relay with manual", "relay-manual", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual = sender("").Spec.Proxy.Manual }, relayShape),
		Entry("sender without platform", "sender-no-platform", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Platform, m.Spec.Proxy.Manual = "", nil }, peerShape),
		Entry("sender without link", "sender-no-link", sender, func(m *v1beta1.Migration) { m.Spec.Proxy.Link = nil }, peerShape),
		Entry("sender with peers", "sender-peers", sender, func(m *v1beta1.Migration) { m.Spec.Proxy.Peers = peers }, peerShape),
		Entry("receiver without platform", "receiver-no-platform", receiver,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Platform, m.Spec.Proxy.Manual = "", nil }, peerShape),
		Entry("receiver without link", "receiver-no-link", receiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Link = nil }, peerShape),
		Entry("receiver with peers", "receiver-peers", receiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Peers = peers }, peerShape),

		Entry("platform manual without manual", "manual-none", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual = nil }, manualShape),
		Entry("manual sender with instances only", "manual-sender", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual = receiver("").Spec.Proxy.Manual }, manualShape),
		Entry("manual receiver with volumes only", "manual-receiver", receiver,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual = sender("").Spec.Proxy.Manual }, manualShape),
		Entry("sender with a WAL volume, filters and the whole WAL", "manual-wal", sender, func(m *v1beta1.Migration) {
			m.Spec.Proxy.Manual.Volumes.PGWAL = testProxyWAL("src-wal")
			m.Spec.Proxy.Manual.Exclude = []string{testProxyExclude, "pgwal:*.backup"}
			m.Spec.Proxy.Manual.WALFiles = v1beta1.ProxyWALFilesAll
		}, ""),
		Entry("receiver with two instances, one with a WAL volume", "manual-instances", receiver, func(m *v1beta1.Migration) {
			b := *m.Spec.Proxy.Manual.Instances[0].DeepCopy()
			b.Name, b.Volumes.PGWAL = "b", testProxyWAL("dst-b-wal")
			m.Spec.Proxy.Manual.Instances = append(m.Spec.Proxy.Manual.Instances, b)
		}, ""),
		Entry("one claim with two directories side by side", "manual-side", sender, func(m *v1beta1.Migration) {
			m.Spec.Proxy.Manual.Volumes.PGWAL = testProxyWAL(testProxySourceClaim)
		}, ""),
		Entry("one claim with the same directory twice", "manual-twice", sender, func(m *v1beta1.Migration) {
			m.Spec.Proxy.Manual.Volumes.PGWAL = &v1beta1.ProxyVolume{ClaimName: testProxySourceClaim, Directory: testProxyDataDir}
		}, overlap),
		Entry("one claim with pgwal inside pgdata", "manual-nested", sender, func(m *v1beta1.Migration) {
			m.Spec.Proxy.Manual.Volumes.PGWAL = &v1beta1.ProxyVolume{ClaimName: testProxySourceClaim, Directory: "pg17/pg_wal"}
		}, overlap),
		Entry("one claim with pgdata inside pgwal, on an instance", "manual-nested-instance", receiver, func(m *v1beta1.Migration) {
			v := &m.Spec.Proxy.Manual.Instances[0].Volumes
			v.PGData.Directory, v.PGWAL = "pgroot/data", &v1beta1.ProxyVolume{ClaimName: v.PGData.ClaimName, Directory: "pgroot"}
		}, overlap),
		Entry("a data volume without a claim", "manual-no-claim", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Volumes.PGData.ClaimName = "" }, "spec.proxy.manual.volumes.pgdata.claimName"),
		Entry("a WAL volume without a directory", "manual-wal-no-directory", sender, func(m *v1beta1.Migration) {
			m.Spec.Proxy.Manual.Volumes.PGWAL = &v1beta1.ProxyVolume{ClaimName: "src-wal"}
		}, "spec.proxy.manual.volumes.pgwal.directory"),
		Entry("an instance without a data directory", "manual-instance-no-directory", receiver,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances[0].Volumes.PGData.Directory = "" },
			"spec.proxy.manual.instances[0].volumes.pgdata.directory"),
		Entry("an exclude pattern without a volume", "manual-exclude", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Exclude = []string{"lost+found"} }, "spec.proxy.manual.exclude[0]"),
		Entry("an exclude pattern with an unknown volume", "manual-exclude-volume", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Exclude = []string{"data:x"} }, "spec.proxy.manual.exclude[0]"),
		Entry("an unknown walFiles value", "manual-walfiles", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.WALFiles = "some" }, "spec.proxy.manual.walFiles"),
		Entry("a session id that is no DNS label", "session-label", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Session.ID = "Move_01" }, "spec.proxy.session.id"),
		Entry("a session id above 32 characters", "session-long", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Session.ID = strings.Repeat("a", 33) }, "spec.proxy.session.id"),
		Entry("an unknown role", "role-unknown", relay,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Role = "writer" }, "Unsupported value"),
		Entry("more than 64 channels", "channels", sender,
			func(m *v1beta1.Migration) { m.Spec.Proxy.Transfer.Channels = 65 }, "spec.proxy.transfer.channels"),
	)

	DescribeTable("the directory of a volume",
		func(directory string, valid bool) {
			m := sender("proxy-directory")
			m.Spec.Proxy.Manual.Volumes.PGData.Directory = directory
			err := k8sClient.Create(ctx, m)
			if valid {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				return
			}
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring("spec.proxy.manual.volumes.pgdata.directory")))
		},
		Entry(nil, testProxyDataDir, true),
		Entry(nil, testProxyWALDir, true),
		Entry(nil, "pgroot/data", true),
		Entry(nil, "17/main", true),
		Entry(nil, "", false),
		Entry(nil, "/abs", false),
		Entry(nil, "../x", false),
		Entry(nil, "a/../b", false),
		Entry(nil, ".hidden", false),
		Entry(nil, "a//b", false),
		Entry(nil, "a/", false),
	)

	// A manifest of the old shape, as kubectl sends it: with strict field
	// validation, so a field that the schema lacks is an error and not a warning.
	DescribeTable("refuses the shape of spec.proxy.manual that earlier release candidates had",
		func(gv schema.GroupVersion, name string, base func(string) *v1beta1.Migration, change func(manual map[string]any), wantErr string) {
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(base(fmt.Sprintf("proxy-old-%s-%s", gv.Version, name)))
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			manual, found, err := unstructured.NestedMap(u.Object, "spec", "proxy", "manual")
			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeTrue())
			change(manual)
			Expect(unstructured.SetNestedMap(u.Object, manual, "spec", "proxy", "manual")).To(Succeed())
			err = k8sClient.Create(ctx, u, strict)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Delete(ctx, u)).To(Succeed())
				return
			}
			Expect(err).To(HaveOccurred())
			Expect(apierrors.IsInvalid(err) || apierrors.IsBadRequest(err)).To(BeTrue(), "expected a refusal, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		oldProxyShapeEntries(v1beta1.GroupVersion),
		oldProxyShapeEntries(v1alpha1.GroupVersion),
	)

	It("stores a proxy Migration without source and target, with the defaults", func() {
		m := sender("proxy-stored")
		m.Spec.Proxy.Transfer.ChunkSize = ptr.To(resource.MustParse("32Mi"))
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })

		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(v1beta1.GroupVersion.WithKind("Migration"))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), u)).To(Succeed())
		spec := u.Object["spec"].(map[string]any)
		Expect(spec).NotTo(Or(HaveKey("source"), HaveKey("target"), HaveKey("follow"), HaveKey("verification")))
		Expect(spec["proxy"]).To(And(HaveKeyWithValue("runAsUser", int64(26)),
			HaveKeyWithValue("transfer", HaveKeyWithValue("channels", int64(4)))))
	})

	It("pins role, session, platform, clusterRef, manual and clone.mode, and leaves the rest mutable", func() {
		m := managed(sender, v1beta1.ProxyPlatformCrunchyPGO)("proxy-immutable")
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, m) })
		manual := sender("proxy-immutable-manual")
		Expect(k8sClient.Create(ctx, manual)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, manual) })

		rejects := func(of *v1beta1.Migration, wantErr string, mutate func(*v1beta1.Migration)) {
			GinkgoHelper()
			got := &v1beta1.Migration{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(of), got)).To(Succeed())
			mutate(got)
			err := k8sClient.Update(ctx, got)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		}
		rejects(m, "role is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Role = v1beta1.ProxyRoleReceiver })
		rejects(m, "session is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Session.ID = "move-02" })
		rejects(m, "session is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Session.SecretRef.Name = "proxy-move-02" })
		rejects(m, "platform is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Platform = v1beta1.ProxyPlatformPerconaPG })
		rejects(m, "clusterRef is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.ClusterRef.Name = "db-2" })
		rejects(m, "clusterRef is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.ClusterRef = nil })
		rejects(m, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual = manual.Spec.Proxy.Manual })
		rejects(manual, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual.Volumes.PGData.ClaimName = "src-data-2" })
		rejects(manual, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual.Volumes.PGData.Directory = "pg18" })
		rejects(manual, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual.Volumes.PGWAL = testProxyWAL("src-wal") })
		rejects(manual, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual.Exclude = []string{testProxyExclude} })
		rejects(manual, "manual is immutable", func(g *v1beta1.Migration) { g.Spec.Proxy.Manual.WALFiles = v1beta1.ProxyWALFilesAll })
		rejects(manual, "clusterRef is immutable", func(g *v1beta1.Migration) {
			g.Spec.Proxy.ClusterRef = &v1beta1.ProxyLocalRef{Name: "db"}
		})
		for _, wantErr := range []string{modeImmutable, "source and target cannot be added or removed"} {
			rejects(m, wantErr, func(g *v1beta1.Migration) {
				g.Spec = validMigration("").Spec
			})
		}

		// Control: a typed read-modify-write passes, so the object stays usable.
		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		got.Spec.Proxy.Approvals.Downtime = "token"
		got.Spec.Proxy.PeerFacts = map[string]string{"systemIdentifier": "1"}
		got.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkDial, Address: "relay.example:5432"}
		got.Spec.Proxy.Transfer.Channels = 8
		got.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, got)).To(Succeed())
	})

	// A typed client always sends clone: {}, a manifest can leave spec.clone out.
	// Both are objects that exist today, and both must stay valid and mutable.
	DescribeTable("keeps a pgcopydb Migration without clone.mode valid and mutable",
		func(gv schema.GroupVersion, withClone bool) {
			name := fmt.Sprintf("proxy-legacy-%s-%t", gv.Version, withClone)
			obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(validMigration(name))
			Expect(err).NotTo(HaveOccurred())
			u := &unstructured.Unstructured{Object: obj}
			u.SetGroupVersionKind(gv.WithKind("Migration"))
			if !withClone {
				unstructured.RemoveNestedField(u.Object, "spec", "clone")
			}
			Expect(k8sClient.Create(ctx, u)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })

			Expect(unstructured.SetNestedField(u.Object, true, "spec", "suspend")).To(Succeed())
			Expect(unstructured.SetNestedField(u.Object, int64(8), "spec", "clone", "tableJobs")).To(Succeed())
			Expect(k8sClient.Update(ctx, u)).To(Succeed())
			Expect(unstructured.SetNestedField(u.Object, v1beta1.CloneModePGCopyDB, "spec", "clone", "mode")).To(Succeed())
			Expect(k8sClient.Update(ctx, u)).To(Succeed())

			// It cannot become a proxy Migration, whatever else the update moves.
			relayObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(relay(name))
			Expect(err).NotTo(HaveOccurred())
			u.Object["spec"] = relayObj["spec"]
			err = k8sClient.Update(ctx, u)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got: %v", err)
			Expect(err).To(MatchError(ContainSubstring(modeImmutable)))
		},
		Entry("v1beta1, typed", v1beta1.GroupVersion, true),
		Entry("v1beta1, manifest", v1beta1.GroupVersion, false),
		Entry("v1alpha1, typed", v1alpha1.GroupVersion, true),
		Entry("v1alpha1, manifest", v1alpha1.GroupVersion, false),
	)

	It("enforces the proxy rules on v1alpha1 too", func() {
		obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(relay("proxy-alpha"))
		Expect(err).NotTo(HaveOccurred())
		u := &unstructured.Unstructured{Object: obj}
		u.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("Migration"))
		Expect(k8sClient.Create(ctx, u)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, u) })

		Expect(unstructured.SetNestedField(u.Object, v1beta1.ProxyRoleSender, "spec", "proxy", "role")).To(Succeed())
		Expect(k8sClient.Update(ctx, u)).To(MatchError(ContainSubstring("role is immutable")))

		bad := u.DeepCopy()
		bad.SetName("proxy-alpha-bad")
		bad.SetResourceVersion("")
		Expect(unstructured.SetNestedField(bad.Object, v1beta1.ProxyRoleRelay, "spec", "proxy", "role")).To(Succeed())
		unstructured.RemoveNestedField(bad.Object, "spec", "proxy", "peers")
		Expect(k8sClient.Create(ctx, bad)).To(MatchError(ContainSubstring(relayShape)))
	})
})
