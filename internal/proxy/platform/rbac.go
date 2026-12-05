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

// The connectors read every object through the reader that is not cached, so
// no rule has watch, and the manager starts in a cluster without these CRDs.
// The chart renders this role only with proxy.enabled.

// +kubebuilder:rbac:groups=postgres-operator.crunchydata.com,resources=postgresclusters,verbs=get;patch
// +kubebuilder:rbac:groups=pgv2.percona.com,resources=perconapgclusters,verbs=get;patch
// +kubebuilder:rbac:groups=upstream.pgv2.percona.com,resources=postgresclusters,verbs=get
// +kubebuilder:rbac:groups=upstream.pgv2.percona.com,resources=postgresclusters/status,verbs=patch
// +kubebuilder:rbac:groups=pgv2.percona.com,resources=perconapgbackups,verbs=get;list;create
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;patch
// +kubebuilder:rbac:groups="",resources=endpoints,verbs=get;patch
