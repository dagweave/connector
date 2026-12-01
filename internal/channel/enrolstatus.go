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

package channel

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
)

// tokenRetryAfter is how long a token dagweave refused for good waits before it
// is sent again unchanged. A new token in the Secret is tried on the next pass.
const tokenRetryAfter = 10 * time.Minute

// conditionEnrolled is the ConnectorConfig condition the Runner owns.
const conditionEnrolled = "Enrolled"

// Reasons on the Enrolled condition when enrolment fails.
const (
	reasonTokenInvalid        = "TokenInvalid"
	reasonTokenExpired        = "TokenExpired"
	reasonTokenAlreadyUsed    = "TokenAlreadyUsed"
	reasonTokenRejected       = "TokenRejected"
	reasonKeyAlreadyBound     = "KeyAlreadyBound"
	reasonSecretMissing       = "SecretMissing"
	reasonInvalidEndpoint     = "InvalidEndpoint"
	reasonEndpointUnreachable = "EndpointUnreachable"
	reasonEnrolmentFailed     = "EnrolmentFailed"
)

// enrolError is an enrolment failure said the way an operator reads it: a
// condition reason, and a message that names the fix.
type enrolError struct {
	reason  string
	message string
	err     error
	// permanent means retrying the same token cannot succeed.
	permanent bool
	// repeat marks a refusal answered from the cache, which was already logged.
	repeat bool
}

func (e *enrolError) Error() string { return e.message }
func (e *enrolError) Unwrap() error { return e.err }

// rejectedToken remembers the last token and key dagweave refused for good.
type rejectedToken struct {
	key string
	at  time.Time
	err *enrolError
}

func newTokenFix(namespace string) string {
	return "Get a new token in Dagweave: open Settings, Clusters, remove this cluster and add it again. Then put " +
		"it in the enrolment Secret under enrollment-token, with your secret tool or with helm upgrade <release> <chart> -n " +
		namespace + " --reset-then-reuse-values --set-string enrollment.token=<new token>, " +
		"and the connector tries the new token within a minute."
}

// identitySecretError says the connector could not read or write the Secret it
// keeps its own keypair and id in.
func identitySecretError(err error, key types.NamespacedName) *enrolError {
	return &enrolError{reason: reasonSecretMissing, err: err,
		message: fmt.Sprintf("could not read or write the connector's identity Secret %s: %v. "+
			"The chart's enrollment Role grants create on Secrets in this namespace and get and update on this one",
			key, err)}
}

// enrolRPCError turns what the Enroll call returned into an enrolError.
func enrolRPCError(err error, endpoint, namespace string) *enrolError {
	said := err.Error()
	var ce *connect.Error
	if errors.As(err, &ce) {
		said = ce.Message()
	}
	rejected := func(reason, why string) *enrolError {
		return &enrolError{reason: reason, err: err, permanent: true,
			message: fmt.Sprintf("Dagweave rejected the enrolment token: %s. %s", why, newTokenFix(namespace))}
	}
	switch code := connect.CodeOf(err); {
	case code == connect.CodeUnauthenticated:
		return rejected(reasonTokenInvalid, "it does not know this token, which is mistyped or was already spent by an earlier install")
	case code == connect.CodePermissionDenied && strings.Contains(said, "expired"):
		return rejected(reasonTokenExpired, "it has expired, since a token lasts 24 hours from when the connector was added")
	case code == connect.CodePermissionDenied && strings.Contains(said, "already been used"):
		return rejected(reasonTokenAlreadyUsed, "it has already been used")
	case code == connect.CodePermissionDenied && strings.Contains(said, "already bound"):
		return &enrolError{reason: reasonKeyAlreadyBound, err: err, permanent: true,
			message: "Dagweave refused this connector's keypair, because an earlier install already enrolled with it. " +
				"Delete the connector's identity Secret in " + namespace + ", and remove private-key and public-key " +
				"from the enrolment Secret if an older connector left them there. The connector then makes a new " +
				"keypair and enrols again within a minute."}
	case code == connect.CodePermissionDenied:
		return rejected(reasonTokenRejected, said)
	case code == connect.CodeUnavailable || code == connect.CodeDeadlineExceeded:
		return &enrolError{reason: reasonEndpointUnreachable, err: err,
			message: fmt.Sprintf("could not reach Dagweave at %s to enrol, and will keep trying: %s", endpoint, said)}
	}
	return &enrolError{reason: reasonEnrolmentFailed, err: err,
		message: fmt.Sprintf("enrolment with Dagweave at %s failed, and will be retried: %v", endpoint, err)}
}

// enrolSecretError says what is wrong with the enrolment Secret.
func enrolSecretError(err error, namespace, name string) *enrolError {
	if apierrors.IsNotFound(err) {
		return &enrolError{reason: reasonSecretMissing, err: err,
			message: fmt.Sprintf("the enrolment Secret %s/%s does not exist. Install the chart with "+
				"--set-string enrollment.token=<token>, or create the Secret with the token under enrollment-token", namespace, name)}
	}
	return &enrolError{reason: reasonSecretMissing, err: err,
		message: fmt.Sprintf("could not read the enrolment token from Secret %s/%s: %v", namespace, name, err)}
}

// recordEnrolmentFailure puts the failure on the Enrolled condition, so
// kubectl get connectorconfig says why the connector is not enrolled. It writes
// only when the reason or message changed, since the same failure repeats.
func (r *Runner) recordEnrolmentFailure(ctx context.Context, reason, message string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cfg, err := r.loadConfig(ctx)
		if err != nil {
			return err
		}
		changed := meta.SetStatusCondition(&cfg.Status.Conditions, metav1.Condition{
			Type:               conditionEnrolled,
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: cfg.Generation,
		})
		if !changed && !cfg.Status.Enrolled {
			return nil
		}
		cfg.Status.Enrolled = false
		return r.Client.Status().Update(ctx, cfg)
	})
}
