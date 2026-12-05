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

package v1beta1_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/runtime"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"sigs.k8s.io/yaml"

	v1alpha1 "github.com/ydixken/pgcopydb-operator/api/v1alpha1"
	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The messages of the proxy rules, as the CRD carries them.
const (
	msgProxyNeedsBlock   = "clone.mode proxy requires spec.proxy"
	msgProxyForbids      = "clone.mode proxy forbids source, target, follow and verification"
	msgEndpointsRequired = "source and target are required unless clone.mode is proxy"
	msgBlockNeedsProxy   = "spec.proxy requires clone.mode proxy"
	msgModeImmutable     = "clone.mode is immutable"
	msgEndpointsFixed    = "source and target cannot be added or removed"
	msgRelayShape        = "role relay requires peers and forbids platform, clusterRef, link and manual"
	msgPeerShape         = "roles sender and receiver require platform and link and forbid peers"
	msgManualShape       = "platform manual requires manual, with volumes for a sender and instances for a receiver"
	msgManagedShape      = "platforms crunchy-pgo and percona-pg require clusterRef and forbid manual"
	msgSourceInstance    = "sourceInstance requires role sender and platform crunchy-pgo"
	msgSourceFixed       = "sourceInstance is immutable: create a separate Migration"
	msgStanzaRequired    = "platform percona-pg requires postCopy.recreateStanza"
	msgClusterRefFixed   = "clusterRef is immutable"
	msgManualFixed       = "manual is immutable"
	msgMinItems          = "should have at least 1 items"
	msgVolumesOverlap    = "pgdata and pgwal must not name the same directory of one claim, or one inside the other"
	msgNotAnObject       = "must be of type object"
	msgExcludePattern    = "proxy.manual.exclude[0] in body should match"
	msgUnsupportedValue  = "Unsupported value"
)

// Valid specs, one per shape. A case applies a JSON merge patch to one of them.
const (
	pgcopydbSpec = `
source: {host: source, username: migration}
target: {host: target, username: migration}
`
	relaySpec = `
clone: {mode: proxy}
proxy:
  role: relay
  session: {id: move-01, secretRef: {name: proxy-move-01}}
  peers:
    sender: {mode: dial, address: "source.example:5432"}
    receiver: {mode: listen}
`
	senderSpec = `
clone: {mode: proxy}
proxy:
  role: sender
  session: {id: move-01, secretRef: {name: proxy-move-01}}
  platform: manual
  link: {mode: listen}
  manual:
    volumes:
      pgdata: {claimName: src-data, directory: pg17}
`
	receiverSpec = `
clone: {mode: proxy}
proxy:
  role: receiver
  session: {id: move-01, secretRef: {name: proxy-move-01}}
  platform: manual
  link: {mode: dial, address: "relay.example:5432"}
  manual:
    instances:
      - name: a
        volumes:
          pgdata: {claimName: dst-a-data, directory: pg17}
`
	managedSenderSpec = `
clone: {mode: proxy}
proxy:
  role: sender
  session: {id: move-01, secretRef: {name: proxy-move-01}}
  platform: crunchy-pgo
  clusterRef: {name: db}
  link: {mode: listen}
`
	managedReceiverSpec = `
clone: {mode: proxy}
proxy:
  role: receiver
  session: {id: move-01, secretRef: {name: proxy-move-01}}
  platform: percona-pg
  clusterRef: {name: db}
  link: {mode: dial, address: "relay.example:5432"}
  postCopy: {recreateStanza: true}
`
)

// Patches that more than two cases use.
const (
	patchClusterRef    = `proxy: {clusterRef: {name: db}}`
	patchNoClusterRef  = `proxy: {clusterRef: null}`
	patchManualVolumes = `proxy: {manual: {volumes: {pgdata: {claimName: c, directory: d}}}}`
	patchSourcePrimary = `proxy: {sourceInstance: primary}`
	patchSourceReplica = `proxy: {sourceInstance: replica}`
)

// specOf parses a spec and applies the patches in order, each a JSON merge
// patch: a null removes its key. Numbers decode as int64, as in the API server.
func specOf(t *testing.T, base string, patches ...string) map[string]any {
	t.Helper()
	parse := func(text string) map[string]any {
		raw, err := yaml.YAMLToJSON([]byte(text))
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]any{}
		if err := utiljson.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	spec := parse(base)
	for _, patch := range patches {
		mergePatch(spec, parse(patch))
	}
	return spec
}

func mergePatch(dst, patch map[string]any) {
	for key, value := range patch {
		from, isMap := value.(map[string]any)
		into, wasMap := dst[key].(map[string]any)
		switch {
		case value == nil:
			delete(dst, key)
		case isMap && wasMap:
			mergePatch(into, from)
		default:
			dst[key] = value
		}
	}
}

// specSchema is the spec schema of one served version, as the API server validates it.
type specSchema struct {
	structural *structuralschema.Structural
	openAPI    validation.SchemaValidator
	cel        *cel.Validator
}

func specSchemas(t *testing.T) map[string]specSchema {
	t.Helper()
	raw, err := os.ReadFile("../../config/crd/bases/pgcopydb-operator.io_migrations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(raw, &crd); err != nil {
		t.Fatal(err)
	}
	out := map[string]specSchema{}
	for _, version := range crd.Spec.Versions {
		props := version.Schema.OpenAPIV3Schema.Properties["spec"]
		var internal apiextensions.JSONSchemaProps
		if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(&props, &internal, nil); err != nil {
			t.Fatal(err)
		}
		structural, err := structuralschema.NewStructural(&internal)
		if err != nil {
			t.Fatal(err)
		}
		openAPI, _, err := validation.NewSchemaValidator(&internal)
		if err != nil {
			t.Fatal(err)
		}
		out[version.Name] = specSchema{structural, openAPI, cel.NewValidator(structural, false, celconfig.PerCallLimit)}
	}
	if len(out) != 2 {
		t.Fatalf("CRD has %d versions, want 2", len(out))
	}
	return out
}

// validate defaults spec, as the API server does before it validates, and
// returns every schema and CEL error. A nil old validates a create.
func (s specSchema) validate(t *testing.T, spec, old map[string]any) string {
	t.Helper()
	defaulting.Default(spec, s.structural)
	var oldSpec any
	if old != nil {
		defaulting.Default(old, s.structural)
		oldSpec = old
	}
	errs := validation.ValidateCustomResource(field.NewPath("spec"), spec, s.openAPI)
	celErrs, _ := s.cel.Validate(t.Context(), field.NewPath("spec"), s.structural, spec, oldSpec, celconfig.RuntimeCELCostBudget)
	if errs = append(errs, celErrs...); len(errs) == 0 {
		return ""
	}
	return errs.ToAggregate().Error()
}

func checkVerdict(t *testing.T, got, want string) {
	t.Helper()
	if want == "" && got != "" {
		t.Fatalf("rejected a valid spec: %s", got)
	}
	if want != "" && !strings.Contains(got, want) {
		t.Fatalf("errors = %q, want one with %q", got, want)
	}
}

func TestProxyCreateRules(t *testing.T) {
	cases := []struct {
		name, base, patch, want string
	}{
		{"relay", relaySpec, "", ""},
		{"sender manual", senderSpec, "", ""},
		{"receiver manual", receiverSpec, "", ""},
		{"sender managed", managedSenderSpec, "", ""},
		{"sender with takeover", managedSenderSpec, `proxy: {link: {takeover: {service: db-ha}}}`, ""},
		{"receiver managed, every optional block", receiverSpec, `
proxy:
  platform: percona-pg
  clusterRef: {name: db}
  manual: null
  runAsUser: 1001
  link:
    mode: listen
    address: null
    service: {type: LoadBalancer, annotations: {a: b}, loadBalancerSourceRanges: [192.0.2.0/24]}
  transfer: {channels: 64, chunkSize: 64Mi}
  approvals: {stopTarget: t1, dataLoss: t2}
  postCopy: {recreateStanza: true, fullBackup: true}
  peerFacts: {systemIdentifier: "1"}
`, ""},
		{"sender with a WAL volume, filters and the whole WAL", senderSpec, `
proxy:
  manual:
    volumes: {pgwal: {claimName: src-wal, directory: pg17_wal}}
    exclude: ["pgdata:postmaster.opts", "pgwal:archive_status"]
    walFiles: all
`, ""},
		{"receiver with two instances, one with a WAL volume", receiverSpec, `
proxy:
  manual:
    instances:
      - name: a
        volumes:
          pgdata: {claimName: dst-a-data, directory: pg17}
          pgwal: {claimName: dst-a-wal, directory: pg17_wal}
      - name: b
        volumes:
          pgdata: {claimName: dst-b-data, directory: pg17}
`, ""},

		{"pgcopydb without clone", pgcopydbSpec, "", ""},
		{"pgcopydb with empty clone", pgcopydbSpec, `clone: {}`, ""},
		{"pgcopydb named", pgcopydbSpec, `clone: {mode: pgcopydb}`, ""},
		{"unknown mode", pgcopydbSpec, `clone: {mode: physical}`, msgUnsupportedValue},
		{"pgcopydb without source", pgcopydbSpec, `source: null`, msgEndpointsRequired},
		{"pgcopydb without target", pgcopydbSpec, `target: null`, msgEndpointsRequired},
		{"pgcopydb with proxy block", relaySpec, pgcopydbSpec + `clone: null`, msgBlockNeedsProxy},
		{"pgcopydb named with proxy block", relaySpec, pgcopydbSpec + `clone: {mode: pgcopydb}`, msgBlockNeedsProxy},

		{"proxy without block", relaySpec, `proxy: null`, msgProxyNeedsBlock},
		{"proxy with source", relaySpec, `source: {host: db, username: migration}`, msgProxyForbids},
		{"proxy with target", relaySpec, `target: {host: db, username: migration}`, msgProxyForbids},
		{"proxy with follow", relaySpec, `follow: {enabled: false}`, msgProxyForbids},
		{"proxy with verification", relaySpec, `verification: {schema: false}`, msgProxyForbids},

		{"relay without peers", relaySpec, `proxy: {peers: null}`, msgRelayShape},
		{"relay with platform", relaySpec, `proxy: {platform: crunchy-pgo}`, msgRelayShape},
		{"relay with clusterRef", relaySpec, patchClusterRef, msgRelayShape},
		{"relay with link", relaySpec, `proxy: {link: {mode: listen}}`, msgRelayShape},
		{"relay with manual", relaySpec, patchManualVolumes, msgRelayShape},
		{"relay with one peer", relaySpec, `proxy: {peers: {receiver: null}}`, "spec.proxy.peers.receiver: Required value"},
		{"sender without platform", senderSpec, `proxy: {platform: null, manual: null}`, msgPeerShape},
		{"sender without link", senderSpec, `proxy: {link: null}`, msgPeerShape},
		{"sender with peers", senderSpec, `proxy: {peers: {sender: {mode: listen}, receiver: {mode: listen}}}`, msgPeerShape},
		{"receiver without platform", receiverSpec, `proxy: {platform: null, manual: null}`, msgPeerShape},
		{"receiver without link", receiverSpec, `proxy: {link: null}`, msgPeerShape},
		{"receiver with peers", receiverSpec, `proxy: {peers: {sender: {mode: dial}, receiver: {mode: dial}}}`, msgPeerShape},

		{"manual without manual", senderSpec, `proxy: {manual: null}`, msgManualShape},
		{"manual sender with instances only", receiverSpec, `proxy: {role: sender}`, msgManualShape},
		{"manual receiver with volumes only", senderSpec, `proxy: {role: receiver}`, msgManualShape},
		{"manual with empty instances", receiverSpec, `proxy: {manual: {instances: []}}`, msgMinItems},
		{"manual with an instance without volumes", receiverSpec, `proxy: {manual: {instances: [{name: a}]}}`, "instances[0].volumes: Required value"},
		{"volumes in the old list form", senderSpec, `proxy: {manual: {volumes: [{name: pgdata, claimName: c}]}}`, msgNotAnObject},
		{"instance volumes in the old list form", receiverSpec,
			`proxy: {manual: {instances: [{name: a, volumes: [{name: pgdata, claimName: c}]}]}}`, msgNotAnObject},
		{"volumes without pgdata", senderSpec, `proxy: {manual: {volumes: {pgdata: null, pgwal: {claimName: c, directory: d}}}}`,
			"spec.proxy.manual.volumes.pgdata: Required value"},
		{"instance volumes without pgdata", receiverSpec, `proxy: {manual: {instances: [{name: a, volumes: {}}]}}`,
			"instances[0].volumes.pgdata: Required value"},
		{"pgdata without directory", senderSpec, `proxy: {manual: {volumes: {pgdata: {directory: null}}}}`,
			"spec.proxy.manual.volumes.pgdata.directory: Required value"},
		{"pgdata without claimName", senderSpec, `proxy: {manual: {volumes: {pgdata: {claimName: null}}}}`,
			"spec.proxy.manual.volumes.pgdata.claimName: Required value"},
		{"pgwal without directory", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: c}}}}`,
			"spec.proxy.manual.volumes.pgwal.directory: Required value"},
		{"empty directory", senderSpec, `proxy: {manual: {volumes: {pgdata: {directory: ""}}}}`, "should be at least 1 chars long"},
		{"directory of 256 characters", senderSpec, `proxy: {manual: {volumes: {pgdata: {directory: ` + strings.Repeat("d", 256) + `}}}}`,
			"may not be more than 255"},

		{"one claim, the same directory twice", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: src-data, directory: pg17}}}}`, msgVolumesOverlap},
		{"one claim, pgwal inside pgdata", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: src-data, directory: pg17/wal}}}}`, msgVolumesOverlap},
		{"one claim, pgdata inside pgwal", senderSpec, `
proxy:
  manual:
    volumes:
      pgdata: {directory: pgroot/data}
      pgwal: {claimName: src-data, directory: pgroot}
`, msgVolumesOverlap},
		{"one claim, two directories side by side", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: src-data, directory: pg17_wal}}}}`, ""},
		{"two claims, the same directory", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: src-wal, directory: pg17}}}}`, ""},
		{"an instance with one claim and a nested directory", receiverSpec, `
proxy:
  manual:
    instances:
      - name: a
        volumes:
          pgdata: {claimName: dst-a-data, directory: pg17}
          pgwal: {claimName: dst-a-data, directory: pg17/pg_wal}
`, msgVolumesOverlap},

		{"exclude without a volume", senderSpec, `proxy: {manual: {exclude: ["lost+found"]}}`, msgExcludePattern},
		{"exclude with an unknown volume", senderSpec, `proxy: {manual: {exclude: ["data:x"]}}`, msgExcludePattern},
		{"exclude with an empty glob", senderSpec, `proxy: {manual: {exclude: ["pgdata:"]}}`, msgExcludePattern},
		{"walFiles required", senderSpec, `proxy: {manual: {walFiles: required}}`, ""},
		{"walFiles unknown", senderSpec, `proxy: {manual: {walFiles: some}}`, msgUnsupportedValue},
		{"receiver with the sender settings", receiverSpec, `proxy: {manual: {exclude: ["pgwal:x"], walFiles: all}}`, ""},

		{"receiver managed", managedReceiverSpec, "", ""},
		{"managed sender without clusterRef", managedSenderSpec, patchNoClusterRef, msgManagedShape},
		{"managed sender with manual", managedSenderSpec, patchManualVolumes, msgManagedShape},
		{"managed receiver without clusterRef", managedReceiverSpec, patchNoClusterRef, msgManagedShape},
		{"managed receiver with manual", managedReceiverSpec,
			`proxy: {manual: {instances: [{name: a, volumes: {pgdata: {claimName: c, directory: d}}}]}}`, msgManagedShape},
		{"manual with clusterRef", senderSpec, patchClusterRef, ""},
		// The pairings that do not run pass admission: the controller answers them with PlatformUnsupported.
		{"crunchy-pgo receiver", managedReceiverSpec, `proxy: {platform: crunchy-pgo}`, ""},
		{"percona-pg sender", managedSenderSpec, `proxy: {platform: percona-pg, postCopy: {recreateStanza: true}}`, ""},

		{"sourceInstance primary", managedSenderSpec, patchSourcePrimary, ""},
		{"sourceInstance replica, with its approval", managedSenderSpec,
			`proxy: {sourceInstance: replica, approvals: {downtime: uid, replicaLoss: uid}}`, ""},
		{"sourceInstance unknown", managedSenderSpec, `proxy: {sourceInstance: standby}`, msgUnsupportedValue},
		{"sourceInstance on a manual sender", senderSpec, patchSourceReplica, msgSourceInstance},
		{"sourceInstance on a receiver", managedReceiverSpec, patchSourceReplica, msgSourceInstance},
		{"sourceInstance on a crunchy-pgo receiver", managedReceiverSpec,
			`proxy: {platform: crunchy-pgo, sourceInstance: primary}`, msgSourceInstance},
		{"sourceInstance on a relay", relaySpec, patchSourcePrimary, msgSourceInstance},
		{"replicaLoss of 129 characters", managedSenderSpec, `proxy: {approvals: {replicaLoss: ` + strings.Repeat("u", 129) + `}}`,
			"may not be more than 128"},

		{"percona-pg without postCopy", managedReceiverSpec, `proxy: {postCopy: null}`, msgStanzaRequired},
		{"percona-pg with recreateStanza false", managedReceiverSpec, `proxy: {postCopy: {recreateStanza: false}}`, msgStanzaRequired},
		{"percona-pg with the full backup only", managedReceiverSpec,
			`proxy: {postCopy: {recreateStanza: null, fullBackup: true}}`, msgStanzaRequired},
		{"percona-pg with both post-copy steps", managedReceiverSpec, `proxy: {postCopy: {fullBackup: true}}`, ""},
		{"manual receiver without postCopy", receiverSpec, "", ""},

		{"unknown role", relaySpec, `proxy: {role: writer}`, msgUnsupportedValue},
		{"unknown platform", senderSpec, `proxy: {platform: cnpg}`, msgUnsupportedValue},
		{"unknown link mode", senderSpec, `proxy: {link: {mode: both}}`, msgUnsupportedValue},
		{"unknown peer mode", relaySpec, `proxy: {peers: {sender: {mode: both}}}`, msgUnsupportedValue},
		{"unknown service type", senderSpec, `proxy: {link: {service: {type: ExternalName}}}`, msgUnsupportedValue},
		{"session id with capitals", relaySpec, `proxy: {session: {id: Move-01}}`, "spec.proxy.session.id"},
		{"session id of 32 characters", relaySpec, `proxy: {session: {id: ` + strings.Repeat("a", 32) + `}}`, ""},
		{"session id of 33 characters", relaySpec, `proxy: {session: {id: ` + strings.Repeat("a", 33) + `}}`, "may not be more than 32"},
		{"session without secret", relaySpec, `proxy: {session: {secretRef: null}}`, "spec.proxy.session.secretRef: Required value"},
		{"no channels", senderSpec, `proxy: {transfer: {channels: 0}}`, "should be greater than or equal to 1"},
		{"too many channels", senderSpec, `proxy: {transfer: {channels: 65}}`, "should be less than or equal to 64"},
		{"root uid", senderSpec, `proxy: {runAsUser: 0}`, "should be greater than or equal to 1"},
	}
	for version, schema := range specSchemas(t) {
		for _, tc := range cases {
			t.Run(version+"/"+tc.name, func(t *testing.T) {
				checkVerdict(t, schema.validate(t, specOf(t, tc.base, tc.patch), nil), tc.want)
			})
		}
	}
}

// A directory is a relative path of plain names, so it cannot leave its volume.
func TestProxyDirectoryRule(t *testing.T) {
	directories := map[string]bool{
		"pg17": true, "pg17_wal": true, "pgroot/data": true, "17/main": true, "_data.d-1/x": true,
		"/abs": false, "../x": false, "a/../b": false, ".hidden": false, "a//b": false, "a/": false, "a b": false,
	}
	for version, schema := range specSchemas(t) {
		for directory, valid := range directories {
			for _, volume := range []string{"pgdata", "pgwal"} {
				t.Run(version+"/"+volume+"/"+directory, func(t *testing.T) {
					patch := `proxy: {manual: {volumes: {` + volume + `: {claimName: c, directory: "` + directory + `"}}}}`
					want := ""
					if !valid {
						want = "proxy.manual.volumes." + volume + ".directory in body should match"
					}
					checkVerdict(t, schema.validate(t, specOf(t, senderSpec, patch), nil), want)
				})
			}
		}
	}
}

// The API server answers a field that the schema lacks with "unknown field"
// under strict field validation, and drops it otherwise.
func TestProxyRemovedFieldsAreUnknown(t *testing.T) {
	const volume = `{name: pgdata, claimName: c, directory: d}`
	cases := []struct{ base, patch, want string }{
		{senderSpec, `proxy: {manual: {only: ["pgwal:*.history"]}}`, "proxy.manual.only"},
		{senderSpec, `proxy: {manual: {hold: ["pgdata:PG_VERSION"]}}`, "proxy.manual.hold"},
		{senderSpec, `proxy: {manual: {volumes: {pgdata: ` + volume + `}}}`, "proxy.manual.volumes.pgdata.name"},
		{senderSpec, `proxy: {manual: {volumes: {pgwal: ` + volume + `}}}`, "proxy.manual.volumes.pgwal.name"},
		{receiverSpec, `proxy: {manual: {instances: [{name: a, volumes: {pgdata: ` + volume + `}}]}}`,
			"proxy.manual.instances[0].volumes.pgdata.name"},
	}
	for version, schema := range specSchemas(t) {
		for _, tc := range cases {
			t.Run(version+"/"+tc.want, func(t *testing.T) {
				unknown := pruning.PruneWithOptions(specOf(t, tc.base, tc.patch), schema.structural, false,
					structuralschema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})
				if len(unknown) != 1 || unknown[0] != tc.want {
					t.Fatalf("unknown fields = %q, want %q", unknown, tc.want)
				}
			})
		}
	}
}

// The examples are what a reader copies: each one must pass admission, with no field that the schema lacks.
func TestProxyExamples(t *testing.T) {
	files, err := filepath.Glob("../../docs/examples/*-proxy-*.yaml")
	if err != nil || len(files) != 6 {
		t.Fatalf("proxy examples = %v, %v, want 6 files", files, err)
	}
	schema := specSchemas(t)["v1beta1"]
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var obj struct {
				Spec map[string]any `json:"spec"`
			}
			if err := yaml.Unmarshal(raw, &obj); err != nil {
				t.Fatal(err)
			}
			checkVerdict(t, schema.validate(t, obj.Spec, nil), "")
			if unknown := pruning.PruneWithOptions(obj.Spec, schema.structural, false,
				structuralschema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true}); len(unknown) != 0 {
				t.Errorf("unknown fields: %q", unknown)
			}
		})
	}
}

func TestProxyDefaults(t *testing.T) {
	for version, schema := range specSchemas(t) {
		t.Run(version, func(t *testing.T) {
			spec := specOf(t, senderSpec, `proxy: {transfer: {}}`)
			checkVerdict(t, schema.validate(t, spec, nil), "")
			proxy := spec["proxy"].(map[string]any)
			if got := proxy["runAsUser"]; got != int64(26) {
				t.Errorf("runAsUser = %v, want 26", got)
			}
			if got := proxy["transfer"].(map[string]any)["channels"]; got != int64(4) {
				t.Errorf("transfer.channels = %v, want 4", got)
			}
			// A default would appear on relay and receiver objects, where the field is forbidden.
			if _, ok := proxy["sourceInstance"]; ok {
				t.Error("defaulting created proxy.sourceInstance")
			}
			// No schema default may create source, target or proxy: the rules read their presence.
			legacy := specOf(t, pgcopydbSpec)
			checkVerdict(t, schema.validate(t, legacy, nil), "")
			if _, ok := legacy["proxy"]; ok {
				t.Error("defaulting created spec.proxy")
			}
			if _, ok := spec["source"]; ok {
				t.Error("defaulting created spec.source")
			}
		})
	}
}

func TestProxyUpdateRules(t *testing.T) {
	// A case patches old into new, or names another base as new.
	cases := []struct {
		name, old, patch, new, want string
	}{
		{"pgcopydb without clone.mode changes", pgcopydbSpec, `{suspend: true, clone: {tableJobs: 8}}`, "", ""},
		{"pgcopydb gets its mode named", pgcopydbSpec, `clone: {mode: pgcopydb}`, "", ""},
		{"pgcopydb drops its named mode", pgcopydbSpec + `clone: {mode: pgcopydb}`, `clone: null`, "", ""},
		{"pgcopydb to proxy", pgcopydbSpec, "", relaySpec, msgModeImmutable},
		{"proxy to pgcopydb", relaySpec, "", pgcopydbSpec, msgModeImmutable},
		{"pgcopydb to proxy also moves the endpoints", pgcopydbSpec, "", relaySpec, msgEndpointsFixed},
		{"source removed", pgcopydbSpec, `source: null`, "", msgEndpointsFixed},
		{"target removed", pgcopydbSpec, `target: null`, "", msgEndpointsFixed},
		{"source added", relaySpec, `source: {host: db, username: migration}`, "", msgEndpointsFixed},

		{"proxy unchanged", senderSpec, "", "", ""},
		{"approvals, peerFacts, link, transfer and suspend change", managedSenderSpec, `
suspend: true
proxy:
  approvals: {downtime: token}
  peerFacts: {systemIdentifier: "1"}
  link: {mode: dial, address: "relay.example:5432"}
  transfer: {channels: 8}
`, "", ""},
		{"relay peers change", relaySpec, `proxy: {peers: {sender: {address: "source-2.example:5432"}}}`, "", ""},
		{"role", senderSpec, "", receiverSpec, "role is immutable"},
		{"session id", relaySpec, `proxy: {session: {id: move-02}}`, "", "session is immutable"},
		{"session secret", relaySpec, `proxy: {session: {secretRef: {name: proxy-move-02}}}`, "", "session is immutable"},
		{"platform", managedSenderSpec, `proxy: {platform: percona-pg}`, "", "platform is immutable"},
		{"platform to manual", managedSenderSpec, "", senderSpec, "platform is immutable"},
		{"clusterRef", managedSenderSpec, `proxy: {clusterRef: {name: db-2}}`, "", msgClusterRefFixed},
		{"clusterRef removed", managedSenderSpec, patchNoClusterRef, "", msgClusterRefFixed},
		{"clusterRef added", senderSpec, patchClusterRef, "", msgClusterRefFixed},
		{"manual claim", senderSpec, `proxy: {manual: {volumes: {pgdata: {claimName: src-data-2}}}}`, "", msgManualFixed},
		{"manual directory", senderSpec, `proxy: {manual: {volumes: {pgdata: {directory: pg18}}}}`, "", msgManualFixed},
		{"manual WAL volume added", senderSpec, `proxy: {manual: {volumes: {pgwal: {claimName: src-wal, directory: pg17_wal}}}}`, "", msgManualFixed},
		{"manual instance directory", receiverSpec,
			`proxy: {manual: {instances: [{name: a, volumes: {pgdata: {claimName: dst-a-data, directory: pg18}}}]}}`, "", msgManualFixed},
		{"manual filter added", senderSpec, `proxy: {manual: {exclude: ["pgdata:postmaster.opts"]}}`, "", msgManualFixed},
		{"manual walFiles added", senderSpec, `proxy: {manual: {walFiles: all}}`, "", msgManualFixed},
		{"manual added", managedSenderSpec, patchManualVolumes, "", msgManualFixed},
		{"manual removed", senderSpec, `proxy: {manual: null}`, "", msgManualFixed},
		{"sourceInstance kept while the approvals change", managedSenderSpec + `  sourceInstance: replica` + "\n",
			`proxy: {approvals: {downtime: uid, replicaLoss: uid}}`, "", ""},
		{"sourceInstance added", managedSenderSpec, patchSourceReplica, "", msgSourceFixed},
		{"sourceInstance added as primary", managedSenderSpec, patchSourcePrimary, "", msgSourceFixed},
		{"sourceInstance changed", managedSenderSpec + `  sourceInstance: replica` + "\n", patchSourcePrimary, "", msgSourceFixed},
		{"sourceInstance removed", managedSenderSpec + `  sourceInstance: replica` + "\n", `proxy: {sourceInstance: null}`, "", msgSourceFixed},
		{"postCopy of a percona-pg receiver gets the full backup", managedReceiverSpec, `proxy: {postCopy: {fullBackup: true}}`, "", ""},
		{"recreateStanza removed from a percona-pg receiver", managedReceiverSpec, `proxy: {postCopy: {recreateStanza: false}}`, "", msgStanzaRequired},
	}
	for version, schema := range specSchemas(t) {
		for _, tc := range cases {
			t.Run(version+"/"+tc.name, func(t *testing.T) {
				updated := specOf(t, tc.old, tc.patch)
				if tc.new != "" {
					updated = specOf(t, tc.new)
				}
				checkVerdict(t, schema.validate(t, updated, specOf(t, tc.old)), tc.want)
			})
		}
	}
}

// A typed client writes a proxy Migration without source and target, or the
// rule that forbids them in proxy mode would reject every object it sends.
func TestProxyMigrationOmitsEndpoints(t *testing.T) {
	proxy := &v1beta1.ProxySpec{Role: v1beta1.ProxyRoleRelay}
	for _, obj := range []runtime.Object{
		&v1beta1.Migration{Spec: v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{Mode: v1beta1.CloneModeProxy}, Proxy: proxy}},
		&v1alpha1.Migration{Spec: v1alpha1.MigrationSpec{Clone: v1alpha1.CloneOptions{Mode: v1alpha1.CloneModeProxy}}},
	} {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		typed, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if err != nil {
			t.Fatal(err)
		}
		var marshalled map[string]any
		if err := json.Unmarshal(raw, &marshalled); err != nil {
			t.Fatal(err)
		}
		for name, got := range map[string]map[string]any{"json": marshalled, "unstructured": typed} {
			spec := got["spec"].(map[string]any)
			for key := range strings.FieldsSeq("source target follow verification") {
				if _, ok := spec[key]; ok {
					t.Errorf("%T as %s carries spec.%s", obj, name, key)
				}
			}
			if proxy, ok := spec["proxy"].(map[string]any); ok {
				for key := range strings.FieldsSeq("transfer approvals postCopy") {
					if _, ok := proxy[key]; ok {
						t.Errorf("%T as %s carries an empty spec.proxy.%s", obj, name, key)
					}
				}
			}
		}
	}
}
