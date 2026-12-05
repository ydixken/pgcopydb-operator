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

package cli

import (
	"context"
	"errors"
	"flag"
	"io"
)

// cli.go lists the other subcommands in its map. This one adds itself.
func init() { commands["empty"] = runEmpty }

// runEmpty is `manager proxy empty`: it empties the volumes of one target instance before the copy.
func runEmpty(context.Context, *flag.FlagSet, []string, io.Writer) error {
	return errors.New("not implemented")
}
