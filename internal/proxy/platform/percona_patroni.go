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
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// Patroni keeps its state in annotations of Endpoints, which it creates
// itself. They are read as unstructured objects, like every other object that the operator did not create.
var patroniEndpointsGVK = schema.GroupVersionKind{Version: "v1", Kind: "Endpoints"}

const (
	patroniInitialize = "initialize" // on <cluster>-ha-config: the system identifier of the cluster
	patroniLeader     = "leader"     // on <cluster>-ha: the member that holds the leader key
	patroniOptime     = "optime"     // on <cluster>-ha: the last WAL position that a leader reported

	patroniReasonTargetNotStopped     = "TargetNotStopped"
	patroniReasonStateMissing         = "PatroniStateMissing"
	patroniReasonStateForeign         = "PatroniStateForeign"
	patroniReasonSameSystemIdentifier = "SameSystemIdentifier"
)

// patroniEndpoints reads one of the Endpoints of the cluster, or returns nil when it does not exist.
func (p *percona) patroniEndpoints(ctx context.Context, suffix string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(patroniEndpointsGVK)
	err := p.Reader.Get(ctx, types.NamespacedName{Namespace: p.Cluster.Namespace, Name: p.Cluster.Name + suffix}, obj)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return obj, err
}

func (p *percona) patroniForeign(obj *unstructured.Unstructured) *Wait {
	return &Wait{patroniReasonStateForeign, fmt.Sprintf(
		"Endpoints %s/%s does not carry the labels %s=%s and %s=%s-ha: it is not the Patroni state of this cluster, and the operator does not change it",
		obj.GetNamespace(), obj.GetName(), labelCluster, p.Cluster.Name, labelPatroni, p.Cluster.Name)}
}

// PrepareStart makes Patroni accept the copied data: initialize gets the
// system identifier of the copy, and a stale optime goes. Every check comes
// before the first write, and the keys of a running cluster are never touched.
func (p *percona) PrepareStart(ctx context.Context, systemIdentifier string) (*Wait, error) {
	// An empty initialize lets the first member that starts decide which database the cluster is.
	if systemIdentifier == "" || strings.Trim(systemIdentifier, "0123456789") != "" {
		return nil, fmt.Errorf("platform: %q is not a system identifier", systemIdentifier)
	}
	obj, _, err := p.describe(ctx, perconaClusterGVK)
	if err != nil {
		return nil, err
	}
	if wait := p.claimed(obj); wait != nil {
		return wait, nil
	}
	up, err := p.upstream(ctx, obj)
	if err != nil {
		return nil, err
	}
	ref := fmt.Sprintf("%s %s/%s", obj.GetKind(), obj.GetNamespace(), obj.GetName())
	pause, _, _ := unstructured.NestedBool(obj.Object, "spec", "pause")
	unmanaged, _, _ := unstructured.NestedBool(obj.Object, "spec", "unmanaged")
	pods, err := p.databasePods(ctx)
	if err != nil {
		return nil, err
	}
	if !pause || !unmanaged || len(pods) > 0 {
		return &Wait{patroniReasonTargetNotStopped, fmt.Sprintf(
			"%s is not stopped and frozen (spec.pause is %t, spec.unmanaged is %t, %d database pods): "+
				"the operator does not change the Patroni state of a cluster that can run", ref, pause, unmanaged, len(pods))}, nil
	}

	// The upstream reconcile is frozen, so this is still the identifier that the target had before the copy.
	previous, _, _ := unstructured.NestedString(up.Object, "status", "patroni", "systemIdentifier")
	switch previous {
	case "":
		return &Wait{patroniReasonStateMissing, fmt.Sprintf(
			"%s reports no system identifier in status.patroni.systemIdentifier of its upstream object: "+
				"the target was never initialized, and a start would then create a new database", ref)}, nil
	case systemIdentifier:
		return &Wait{patroniReasonSameSystemIdentifier, fmt.Sprintf(
			"%s had the system identifier %s of the copy before the copy: its backup stanza matches the copied data, so the archive "+
				"of the earlier life of the target can give WAL and timeline files to the new data. The operator does not start this target. "+
				"Copy into a target with another system identifier, or finish by hand after you deleted and created the stanza again",
			ref, systemIdentifier)}, nil
	}
	p.Facts[FactPreviousSystemIdentifier] = previous

	config, err := p.patroniEndpoints(ctx, "-ha-config")
	if err != nil {
		return nil, err
	}
	if config == nil {
		return &Wait{patroniReasonStateMissing, fmt.Sprintf(
			"Endpoints %s/%s-ha-config does not exist: Patroni of %s keeps its system identifier there, and a start without it can bring the old database back",
			p.Cluster.Namespace, p.Cluster.Name, ref)}, nil
	}
	if !hasClusterLabels(config, p.Cluster.Name) {
		return p.patroniForeign(config), nil
	}
	leader, err := p.patroniEndpoints(ctx, "-ha")
	if err != nil {
		return nil, err
	}
	if leader != nil {
		if !hasClusterLabels(leader, p.Cluster.Name) {
			return p.patroniForeign(leader), nil
		}
		if member, held := leader.GetAnnotations()[patroniLeader]; held {
			return &Wait{patroniReasonTargetNotStopped, fmt.Sprintf(
				"Endpoints %s/%s has the annotation %s (%q): a member holds the leader key, or its pod was killed before it gave the key back. "+
					"Make sure that the pod is gone, then remove the annotation", leader.GetNamespace(), leader.GetName(), patroniLeader, member)}, nil
		}
	}

	if config.GetAnnotations()[patroniInitialize] != systemIdentifier {
		if err := p.patchCluster(ctx, config, func(o *unstructured.Unstructured) {
			patroniAnnotate(o, func(a map[string]string) { a[patroniInitialize] = systemIdentifier })
		}); err != nil {
			return nil, err
		}
	}
	// A value far above the position of the copy keeps every member out of the leader race, with no end.
	if leader != nil {
		if _, stale := leader.GetAnnotations()[patroniOptime]; stale {
			return nil, p.patchCluster(ctx, leader, func(o *unstructured.Unstructured) {
				patroniAnnotate(o, func(a map[string]string) { delete(a, patroniOptime) })
			})
		}
	}
	return nil, nil
}

func patroniAnnotate(obj *unstructured.Unstructured, change func(map[string]string)) {
	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	change(annotations)
	obj.SetAnnotations(annotations)
}
