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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// percona is the Target for a cluster of the Percona Operator for PostgreSQL.
type percona struct{ Deps }

// Describe takes the system identifier from the upstream object: the status
// of the PerconaPGCluster has it in another place.
func (p *percona) Describe(ctx context.Context) (Info, error) {
	obj, info, err := p.describe(ctx, perconaClusterGVK)
	if err != nil {
		return Info{}, err
	}
	up, err := p.upstream(ctx, obj)
	if err != nil {
		return Info{}, err
	}
	info.SystemIdentifier, _, _ = unstructured.NestedString(up.Object, "status", "patroni", "systemIdentifier")
	return info, nil
}

func (p *percona) Stop(context.Context) (*Wait, error) { return nil, ErrNotImplemented }

func (p *percona) Freeze(context.Context) (*Wait, error) { return nil, ErrNotImplemented }

func (p *percona) Instances(context.Context) ([]v1beta1.ProxyInstance, error) {
	return nil, ErrNotImplemented
}

func (p *percona) Start(context.Context) (*Wait, error) { return nil, ErrNotImplemented }

func (p *percona) Healthy(context.Context, string) (*Wait, error) { return nil, ErrNotImplemented }

func (p *percona) Release(context.Context, bool) (*Wait, error) { return nil, ErrNotImplemented }
