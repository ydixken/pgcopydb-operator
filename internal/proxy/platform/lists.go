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

// CopyExclude returns the exclude patterns of a sender for a Patroni data directory.
func CopyExclude() []string { return nil }

// KeepList returns the globs for the direct children of the data directory
// that the emptying step leaves on the target.
func KeepList() []string { return nil }

// ClearList returns what the emptying step removes outside the two directories.
func ClearList() []string { return nil }
