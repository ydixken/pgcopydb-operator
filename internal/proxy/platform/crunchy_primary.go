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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The wait reasons of crunchyPrimary.
const (
	crunchyPrimaryReasonPaused   = "SourcePaused"
	crunchyPrimaryReasonStopping = "StoppingSource"
)

// crunchyPrimary is the Source that stops a whole Crunchy PGO cluster and
// copies the volumes of its primary.
type crunchyPrimary struct{ Deps }

func (c *crunchyPrimary) Describe(ctx context.Context) (Info, error) {
	_, info, err := c.describe(ctx, crunchyClusterGVK)
	return info, err
}

// Check refuses a cluster with an instance whose volumes the copy cannot take,
// because the instance that stops last is not known before the stop.
func (c *crunchyPrimary) Check(ctx context.Context) ([]string, *Wait, error) {
	obj, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return nil, nil, err
	}
	sets, err := c.instanceSets(ctx, obj.GetUID())
	if err != nil {
		return nil, nil, err
	}
	if len(sets) == 0 {
		return nil, nil, refuse(ReasonInstanceNotFound, "%s %s controls no instance StatefulSet", info.Kind, c.Cluster)
	}
	for i := range sets {
		if _, err := c.instance(ctx, &sets[i], info, obj.GetUID()); err != nil {
			return nil, nil, err
		}
	}
	return nil, nil, nil
}

// Stop sets spec.shutdown with the claim in one patch, and waits until Crunchy
// PGO stored the last primary and no instance runs. It never freezes the cluster.
func (c *crunchyPrimary) Stop(ctx context.Context) (*Wait, error) {
	obj, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return nil, err
	}
	if wait := c.claimed(obj); wait != nil {
		return wait, nil
	}
	shutdown, _, _ := unstructured.NestedBool(obj.Object, "spec", "shutdown")
	paused, _, _ := unstructured.NestedBool(obj.Object, "spec", "paused")
	if paused && !shutdown {
		return &Wait{crunchyPrimaryReasonPaused, fmt.Sprintf(
			"%s %s has spec.paused true: a paused Crunchy PGO does not act on the stop, so a human must set spec.paused to false first",
			info.Kind, c.Cluster)}, nil
	}
	if !shutdown || info.Claim != c.Session {
		if err := c.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
			c.setClaim(o)
			_ = unstructured.SetNestedField(o.Object, true, "spec", "shutdown")
		}); err != nil {
			return nil, err
		}
	}

	// A restore writes status.startupInstance too, so the name counts only when its own StatefulSet is stopped.
	startup, _, _ := unstructured.NestedString(obj.Object, "status", "startupInstance")
	sets, err := c.instanceSets(ctx, obj.GetUID())
	if err != nil {
		return nil, err
	}
	pods, err := c.databasePods(ctx)
	if err != nil {
		return nil, err
	}
	var left []string
	found := false
	for _, sts := range sets {
		found = found || sts.Name == startup
		if sts.Spec.Replicas == nil || *sts.Spec.Replicas != 0 || sts.Status.Replicas != 0 {
			left = append(left, "StatefulSet "+sts.Name+" is not at zero replicas")
		}
	}
	switch {
	case startup == "":
		left = append(left, "status.startupInstance is empty")
	case !found:
		left = append(left, "the cluster controls no StatefulSet "+startup+", which status.startupInstance names")
	}
	for _, pod := range pods {
		left = append(left, "pod "+pod.Name+" exists")
	}
	if len(left) > 0 {
		msg := fmt.Sprintf("%s %s stops: %s", info.Kind, c.Cluster, strings.Join(left, "; "))
		if paused {
			msg += "; spec.paused is true, and a paused Crunchy PGO does not act on the stop"
		}
		return &Wait{crunchyPrimaryReasonStopping, msg}, nil
	}
	c.Facts[FactSourceMode] = v1beta1.ProxySourcePrimary
	c.Facts[FactSourceInstanceName] = startup
	return nil, nil
}

// Volumes names the volumes of status.startupInstance, the primary that
// stopped last. The sender proves the choice: it refuses a state other than shut down.
func (c *crunchyPrimary) Volumes(ctx context.Context) (v1beta1.ProxyVolumes, error) {
	none := v1beta1.ProxyVolumes{}
	obj, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return none, err
	}
	startup, _, _ := unstructured.NestedString(obj.Object, "status", "startupInstance")
	sets, err := c.instanceSets(ctx, obj.GetUID())
	if err != nil {
		return none, err
	}
	for i := range sets {
		if sets[i].Name == startup {
			inst, err := c.instance(ctx, &sets[i], info, obj.GetUID())
			return inst.Volumes, err
		}
	}
	return none, refuse(ReasonInstanceNotFound,
		"%s %s controls no StatefulSet with the name of status.startupInstance (%q): the instance to copy is not known",
		info.Kind, c.Cluster, startup)
}

// Release removes the claim. spec.shutdown stays: to start the source is the rollback decision of a human.
func (c *crunchyPrimary) Release(ctx context.Context, completed bool) (*Wait, error) {
	return c.release(ctx, crunchyClusterGVK, completed, nil)
}
