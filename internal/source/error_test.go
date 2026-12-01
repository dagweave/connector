/*
Copyright 2026 dagweave.

This program is free software: you can redistribute it and/or modify it
under the terms of the GNU Affero General Public License, version 3, as
published by the Free Software Foundation.

This program is distributed in the hope that it will be useful, but
WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

package source

import (
	"errors"
	"strings"
	"testing"
)

// errDetailedDB mimics the kind of error a driver produces: it names the host,
// the user and the table, which must never be relayed to dagweave.
var errDetailedDB = errors.New(`source: connect postgres: failed to connect to host=db.internal user=readonly database=shop: dial error (table "orders")`)

// TestPerimeterErrorSeparatesPublicFromDetailed checks that a wrapped driver
// error exposes only a generic message (PublicMessage), while the detailed
// host/table cause is still available via Error()/Unwrap() for the connector's
// local logs.
func TestPerimeterErrorSeparatesPublicFromDetailed(t *testing.T) {
	wrapped := wrapPerimeter(msgGetFailed, errDetailedDB)

	// Public message is generic: no host, user or table leaks across the perimeter.
	pub := PublicMessage(wrapped)
	if pub != msgGetFailed {
		t.Errorf("PublicMessage = %q, want %q", pub, msgGetFailed)
	}
	for _, secret := range []string{"db.internal", "readonly", "orders", "host=", "user="} {
		if strings.Contains(pub, secret) {
			t.Errorf("PublicMessage leaked %q across the perimeter: %q", secret, pub)
		}
	}

	// The detailed cause survives for local logging (Error() and errors.Is/As).
	if !strings.Contains(wrapped.Error(), "db.internal") || !strings.Contains(wrapped.Error(), "orders") {
		t.Errorf("wrapped.Error() lost the detailed cause: %q", wrapped.Error())
	}
	if !errors.Is(wrapped, errDetailedDB) {
		t.Error("wrapped error does not unwrap to its detailed cause")
	}
}

// TestPublicMessageCatchAll confirms an error that was never wrapped still cannot
// leak its detail across the perimeter: PublicMessage falls back to the generic
// catch-all.
func TestPublicMessageCatchAll(t *testing.T) {
	if got := PublicMessage(errDetailedDB); got != msgReadFailed {
		t.Errorf("PublicMessage(bare) = %q, want %q", got, msgReadFailed)
	}
	if got := PublicMessage(errDetailedDB); strings.Contains(got, "db.internal") {
		t.Errorf("PublicMessage(bare) leaked host: %q", got)
	}
	if got := PublicMessage(nil); got != "" {
		t.Errorf("PublicMessage(nil) = %q, want empty", got)
	}
}

// TestWrapPerimeterNoDoubleWrapAndNilSafe confirms wrapPerimeter is a no-op on nil
// and never re-wraps an already-wrapped error (so the first, operation-specific
// message wins).
func TestWrapPerimeterNoDoubleWrapAndNilSafe(t *testing.T) {
	if err := wrapPerimeter(msgGetFailed, nil); err != nil {
		t.Errorf("wrapPerimeter(nil) = %v, want nil", err)
	}
	once := wrapPerimeter(msgGetFailed, errDetailedDB)
	twice := wrapPerimeter(msgListFailed, once)
	if PublicMessage(twice) != msgGetFailed {
		t.Errorf("double-wrap changed the public message to %q, want %q", PublicMessage(twice), msgGetFailed)
	}
}
