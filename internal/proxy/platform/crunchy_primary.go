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

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// crunchyPrimary is the Source that stops a whole Crunchy PGO cluster and
// copies the volumes of its primary.
type crunchyPrimary struct{ Deps }

func (c *crunchyPrimary) Describe(ctx context.Context) (Info, error) {
	_, info, err := c.describe(ctx, crunchyClusterGVK)
	return info, err
}

func (c *crunchyPrimary) Check(context.Context) ([]string, *Wait, error) {
	return nil, nil, ErrNotImplemented
}

func (c *crunchyPrimary) Stop(context.Context) (*Wait, error) { return nil, ErrNotImplemented }

func (c *crunchyPrimary) Volumes(context.Context) (v1beta1.ProxyVolumes, error) {
	return v1beta1.ProxyVolumes{}, ErrNotImplemented
}

func (c *crunchyPrimary) Release(context.Context, bool) (*Wait, error) { return nil, ErrNotImplemented }
