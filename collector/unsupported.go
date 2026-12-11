// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// New in postgres_exporter_ng, 2026. No copyright line: this is newly written
// code and its holder is not settled, so none is asserted.

package collector

import (
	"errors"
	"fmt"
)

// Why a collector cannot run on this server. A closed set, because it labels a
// published series.
const (
	// UnsupportedVersion: this PostgreSQL version does not have what the
	// collector reads.
	UnsupportedVersion = "version"
	// UnsupportedDistribution: this distribution does not have it. Aurora is
	// the only one today.
	UnsupportedDistribution = "distribution"
)

// unsupportedError is a collector saying it cannot run here, which is neither
// success nor failure.
//
// Nothing is wrong with the server. It does not have the feature, which is a
// fact about the server rather than a fault, so reporting this as a failure
// would wake an operator alerting on failures for a supported configuration.
// Reporting it as a success, which is what returning nil did, says the
// collector just worked when it has never run and cannot.
type unsupportedError struct {
	reason string
}

func (e unsupportedError) Error() string {
	return fmt.Sprintf("not supported on this server (%s)", e.reason)
}

// Unsupported says a collector cannot run on this server, for one of the two
// bounded reasons above.
//
// Passing any other string is a programming error rather than a label: the
// reason is published, so an open set is a cardinality problem.
func Unsupported(reason string) error {
	switch reason {
	case UnsupportedVersion, UnsupportedDistribution:
		return unsupportedError{reason: reason}
	default:
		panic("collector: unsupported reason must be version or distribution, got " + reason)
	}
}

// unsupportedReason reports whether err says the collector cannot run here,
// and why.
func unsupportedReason(err error) (string, bool) {
	var u unsupportedError
	if errors.As(err, &u) {
		return u.reason, true
	}
	return "", false
}
