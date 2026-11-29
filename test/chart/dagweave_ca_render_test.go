/*
Copyright 2026 dagweave.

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

package chart

import (
	"strings"
	"testing"
)

// A dagweave inside a private network is signed by that network's own CA. The
// chart has to hand that CA to the connector by mounting a file, because an env
// var alone cannot. The connector will not send an enrolment token over anything
// but TLS, and cannot verify TLS it has no root for, so without this such an
// operator cannot enrol at all.
func TestAPrivateCAReachesTheConnector(t *testing.T) {
	out := renderRaw(t, "--set", "dagweaveCA.secretName=corp-ca")

	for _, want := range []string{
		"name: SSL_CERT_DIR",
		"mountPath: /etc/dagweave-ca",
		"secretName: corp-ca",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("a chart given a CA secret does not render %q, so the bundle never reaches the pod", want)
		}
	}

	// The reason for the DIR form. SSL_CERT_FILE replaces the public roots, so an
	// operator who set a private CA would lose every other certificate the connector
	// trusts, and would find out somewhere else.
	if strings.Contains(out, "SSL_CERT_FILE") {
		t.Error("the chart sets SSL_CERT_FILE, which replaces the public roots instead of adding to them")
	}
	if !strings.Contains(out, "/etc/dagweave-ca:/etc/ssl/certs") {
		t.Error("SSL_CERT_DIR does not keep the system certificate directory, so the private CA is the only one left")
	}
}

// Nobody who has not asked for it should carry a mount, an env var or a volume.
func TestNoCASecretMeansNoTraceOfOne(t *testing.T) {
	out := renderRaw(t)

	for _, unwanted := range []string{"SSL_CERT_DIR", "dagweave-ca"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("a default install renders %q, which nobody asked for", unwanted)
		}
	}
}
