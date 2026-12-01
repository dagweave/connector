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
	"fmt"
)

// Generic, non-sensitive messages the connector relays to dagweave for a
// source-read failure. The detailed cause (host, table, DB error, key prefix) is
// never carried in these strings; it is kept only for the connector's local logs.
// Dagweave and the author never see a source's host, table or credentials.
const (
	msgListFailed = "source read failed: could not read from the data source"
	msgGetFailed  = "source read failed: could not read the item"
	// msgReadFailed is the catch-all for an error that was not wrapped with an
	// operation-specific message, so a bare error can never leak its detail across
	// the perimeter.
	msgReadFailed = "source read failed"
	// Names no host, table or bucket, so it is safe to relay across the perimeter.
	msgQueryUnsupported = "source read failed: this connector does not support a query filter"
	// msgConfigInvalid is the one failure class that says what went wrong, because
	// the operator has to be able to tell a Secret they labelled wrongly from one
	// they keyed wrongly, and a kubectl logs round trip is a poor way to learn it.
	// It names the Secret key at fault and never the operator's value for it: the
	// keys are a fixed, documented set (docs/security.md), so which one is wrong
	// says nothing about the cluster, while the value is the host, table or column
	// name that must stay inside the cluster.
	msgConfigInvalid = "source read failed: the source Secret is misconfigured: check its %q key"
)

// errQueryUnsupported arrives pre-wrapped so the reader's perimeter defer keeps this specific message instead of flattening it to msgListFailed.
var errQueryUnsupported = &perimeterError{
	public: msgQueryUnsupported,
	cause:  errors.New("source: ListSourceItems.query filter is not implemented by any driver"),
}

// perimeterError separates a source-read failure's detailed cause (host, table,
// DB error; safe only for the connector's local logs) from a generic public
// message that is safe to relay to dagweave. Error() and Unwrap() expose the
// detailed cause so the channel's existing log.Error(err, ...) records the full
// detail locally; the channel relays only PublicMessage(err) to dagweave.
type perimeterError struct {
	public string
	cause  error
}

func (e *perimeterError) Error() string { return e.cause.Error() }
func (e *perimeterError) Unwrap() error { return e.cause }

// configError tags a source-config failure so it is relayed as itself and not
// as the same read failure a missing Secret produces. key is the Secret key at
// fault and is the only thing relayed; cause carries the operator's value for it
// and stays in the connector's own log.
func configError(key string, cause error) error {
	return &perimeterError{public: fmt.Sprintf(msgConfigInvalid, key), cause: cause}
}

// wrapPerimeter tags err with a generic public message for the perimeter while
// keeping the detailed cause for local logging. It is a no-op on a nil error and
// never double-wraps.
func wrapPerimeter(public string, err error) error {
	if err == nil {
		return nil
	}
	var pe *perimeterError
	if errors.As(err, &pe) {
		return err
	}
	return &perimeterError{public: public, cause: err}
}

// PublicMessage returns the generic, non-sensitive message that is safe to relay
// to dagweave for err. For a wrapped perimeterError it is that error's generic
// message; for any other error it is the catch-all msgReadFailed, so an error
// that was never wrapped still cannot leak its detail.
func PublicMessage(err error) string {
	if err == nil {
		return ""
	}
	var pe *perimeterError
	if errors.As(err, &pe) {
		return pe.public
	}
	return msgReadFailed
}
