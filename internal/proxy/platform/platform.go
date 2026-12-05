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

// Package platform connects proxy mode to the operators that manage the
// databases: Crunchy PGO as the source of a sender, the Percona operator as the
// target of a receiver. A connector reads and patches the objects of those
// operators as unstructured objects, so the manager needs none of their types
// and starts in a cluster without their CRDs.
package platform

import (
	"context"
	"errors"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The keys of status.proxy.facts. No other key is written.
const (
	FactClusterUID              = "clusterUID"
	FactClusterKind             = "clusterKind"
	FactPostgresVersion         = "postgresVersion"
	FactClusterSystemIdentifier = "clusterSystemIdentifier"

	FactSourceMode           = "sourceMode"
	FactSourceInstanceName   = "sourceInstanceName"
	FactPrimaryFlushLSN      = "primaryFlushLSN"
	FactPrimaryXmax          = "primaryXmax"
	FactPrimaryCaptureEpoch  = "primaryCaptureEpoch"
	FactReplicaReplayLSN     = "replicaReplayLSN"
	FactPrimaryXidsAfterStop = "primaryXidsAfterStop"
	FactUnloggedRelations    = "unloggedRelations"
	FactEnabledSubscriptions = "enabledSubscriptions"

	FactInstances                = "instances"
	FactPreviousSystemIdentifier = "previousSystemIdentifier"
)

// The annotations on objects of the database operators. The value is spec.proxy.session.id, but for AnnotationCapture.
const (
	AnnotationClaim     = "pgcopydb-operator.io/proxy-claim"     // cluster object: the session that holds it
	AnnotationCompleted = "pgcopydb-operator.io/proxy-completed" // cluster object: the last session that completed on it
	AnnotationHeld      = "pgcopydb-operator.io/proxy-held"      // StatefulSet of a replica: the session that scaled it to zero
	AnnotationCapture   = "pgcopydb-operator.io/proxy-capture"   // the same StatefulSet: the capture facts of that stop, as JSON
)

// The reasons that more than one file of this package gives, or that the frame reads.
const (
	ReasonClaimedByOtherSession = "ClaimedByOtherSession"
	ReasonExecUnavailable       = "ExecUnavailable"
	ReasonStatementFailed       = "StatementFailed"
	ReasonBackupRunning         = "BackupRunning"

	ReasonPostgresVersionUnsupported = "PostgresVersionUnsupported"
	ReasonStandbyClusterUnsupported  = "StandbyClusterUnsupported"
	ReasonVolumesUnsupported         = "VolumesUnsupported"
	ReasonInstanceNotFound           = "InstanceNotFound"
	ReasonUpstreamNotOwned           = "UpstreamNotOwned"
)

// Execer runs a command in one container of a pod and returns its stdout.
type Execer interface {
	InContainer(ctx context.Context, namespace, pod, container string, argv []string) ([]byte, error)
}

// Deps is what a connector works with. It is built for one pass.
type Deps struct {
	Reader  client.Reader        // not cached: every read of a connector goes here
	Client  client.Client        // patches and creates
	Exec    Execer               // nil: a step that needs SQL waits with reason ExecUnavailable
	Cluster types.NamespacedName // the object of clusterRef
	Session string               // spec.proxy.session.id, the value of every marker
	Facts   map[string]string    // status.proxy.facts: a connector reads and adds the Fact keys
}

// Info is what a connector reads from the cluster object, without a side effect.
type Info struct {
	UID              types.UID // of the object in clusterRef: the approval value
	Kind             string    // "PostgresCluster" or "PerconaPGCluster"
	PostgresVersion  int       // spec.postgresVersion
	SystemIdentifier string    // status.patroni.systemIdentifier, "" when the operator has none yet
	DataDir          string    // "pg17": the data directory in the data volume
	WALDir           string    // "pg17_wal": the WAL directory in the WAL volume
	WALLink          string    // "/pgwal/pg17_wal": what <DataDir>/pg_wal points to in a database pod
	Claim            string    // AnnotationClaim, "" when free
	Completed        string    // AnnotationCompleted
}

// Wait says that a step is not done. The frame writes Reason and Message to
// the condition of the step and asks again later.
type Wait struct{ Reason, Message string }

// Refusal is an answer that no later pass can change. A connector makes one
// in Describe, Check, Volumes and Instances, or passes on one of a shared helper.
type Refusal struct {
	Reason string
	Err    error
}

func (r *Refusal) Error() string { return r.Err.Error() }
func (r *Refusal) Unwrap() error { return r.Err }

var (
	ErrUnsupported    = errors.New("platform: this platform does not run for this role")
	ErrNotImplemented = errors.New("platform: not implemented")
	ErrNoExec         = errors.New("platform: no pod exec is configured")
	// ErrClusterReplaced says that the cluster object does not have the UID of Deps.Facts, which the approvals name.
	ErrClusterReplaced = errors.New("platform: the cluster object was replaced")
)

// Source is what a sender needs from the platform of the source cluster.
// A step method returns nil, nil when it is done and a Wait when it is not.
// Any other error is transient.
type Source interface {
	// Describe reads the cluster object. No side effect.
	Describe(ctx context.Context) (Info, error)
	// Check runs before the approval. No side effect. It refuses a cluster whose
	// volumes the copy cannot take. losses lists, one sentence each, what the
	// owner must accept with approvals.replicaLoss. Empty in primary mode.
	Check(ctx context.Context) (losses []string, wait *Wait, err error)
	// Stop makes the instance to copy stop, and waits until its volumes are free.
	Stop(ctx context.Context) (*Wait, error)
	// Volumes names the volumes of the stopped instance.
	Volumes(ctx context.Context) (v1beta1.ProxyVolumes, error)
	// Release gives back what Stop took. It never starts a primary.
	Release(ctx context.Context, completed bool) (*Wait, error)
}

// Target is what a receiver needs from the platform of the target cluster.
// The step methods return as those of Source.
type Target interface {
	Describe(ctx context.Context) (Info, error)
	// Stop sets the stop field and waits until no database pod is left.
	Stop(ctx context.Context) (*Wait, error)
	// Freeze stops the third-party operator from reconciling the cluster.
	Freeze(ctx context.Context) (*Wait, error)
	// Instances names every instance and its volumes, sorted by name. No side effect.
	Instances(ctx context.Context) ([]v1beta1.ProxyInstance, error)
	// PrepareStart writes the Patroni state for data with this system identifier.
	PrepareStart(ctx context.Context, systemIdentifier string) (*Wait, error)
	// Start lifts the freeze, then the stop.
	Start(ctx context.Context) (*Wait, error)
	// Healthy waits for one leader with this identifier and all other instances streaming.
	Healthy(ctx context.Context, systemIdentifier string) (*Wait, error)
	// UpgradeStanza makes the backup stanza accept the copied cluster.
	UpgradeStanza(ctx context.Context) (*Wait, error)
	// ResetStatus makes the third-party operator apply roles, passwords and init SQL again.
	ResetStatus(ctx context.Context) (*Wait, error)
	// StatusSettled waits until the third-party operator has done that.
	StatusSettled(ctx context.Context) (*Wait, error)
	// FullBackup creates the named full backup when it is missing, and waits for it.
	FullBackup(ctx context.Context, name string) (*Wait, error)
	// Release removes the claim. It never lifts the stop or the freeze.
	Release(ctx context.Context, completed bool) (*Wait, error)
}

// NewSource returns ErrUnsupported for every pairing but crunchy-pgo.
// sourceInstance is "", "primary" or "replica".
func NewSource(platformName, sourceInstance string, d Deps) (Source, error) {
	if platformName != v1beta1.ProxyPlatformCrunchyPGO {
		return nil, ErrUnsupported
	}
	switch sourceInstance {
	case "", v1beta1.ProxySourcePrimary:
		return &crunchyPrimary{d}, nil
	case v1beta1.ProxySourceReplica:
		return &crunchyReplica{d}, nil
	}
	return nil, ErrUnsupported
}

// NewTarget returns ErrUnsupported for every platform but percona-pg.
func NewTarget(platformName string, d Deps) (Target, error) {
	if platformName != v1beta1.ProxyPlatformPerconaPG {
		return nil, ErrUnsupported
	}
	return &percona{d}, nil
}
