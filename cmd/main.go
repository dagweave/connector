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

package main

import (
	"crypto/tls"
	"flag"
	"io"
	"os"
	"runtime/debug"
	"strconv"
	"strings"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"go.uber.org/zap/zapcore"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/dagweave/connector/engine"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/selflog"
	// +kubebuilder:scaffold:imports
)

// No +kubebuilder:rbac marker for self-update; the chart grants that one, and docs/security.md explains why.

// splitNamespaces parses the --target-namespaces list, dropping blanks.
func splitNamespaces(csv string) []string {
	var out []string
	for ns := range strings.SplitSeq(csv, ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			out = append(out, ns)
		}
	}
	return out
}

var (
	setupLog = ctrl.Log.WithName("setup")

	// version is the connector build version, injected at link time via
	// -ldflags "-X main.version=...". It defaults to "dev" for local builds and
	// is reported to dagweave at enrollment and on every heartbeat.
	version = "dev"
)

// goMemLimit is the soft memory limit to set: 80% of the container limit the
// chart passes in MEMORY_LIMIT (downward API, bytes), leaving the rest for
// stacks and runtime overhead. It is 0 when GOMEMLIMIT is set, since the Go
// runtime has applied that already, or when there is no usable limit.
func goMemLimit(goMemLimitEnv, containerLimit string) int64 {
	if goMemLimitEnv != "" {
		return 0
	}
	n, err := strconv.ParseInt(containerLimit, 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n / 10 * 8
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var targetNamespaces string
	var runIdentityNamespaces string
	var otlpAddr string
	var logForwardAddr string
	var identitySecret string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&targetNamespaces, "target-namespaces", "",
		"Comma-separated namespaces to serve. Empty watches every namespace. Must match the namespaces the "+
			"chart wrote workload Roles into, or the Argo informers are denied.")
	flag.StringVar(&runIdentityNamespaces, "run-identity-namespaces", "",
		"Comma-separated namespaces the run-identity sweep lists ServiceAccounts in. Must match the namespaces the "+
			"chart bound the run-identity Role into. Empty leaves the identity pass off, which is right for every "+
			"install that configured no run-identity templates: the list is cluster-scoped otherwise, and no chart "+
			"configuration binds this connector cluster-wide, so the API server would refuse it.")
	flag.StringVar(&otlpAddr, "otlp-bind-address", "",
		"Address for the in-cluster OTLP trace receiver, e.g. :4317. Empty leaves it off, which is the default. "+
			"Reachable from inside the cluster only; the chart gives it a ClusterIP Service and no Ingress.")
	flag.StringVar(&logForwardAddr, "log-forward-bind-address", "",
		"Address for the in-cluster log forwarder, e.g. :8082. Empty leaves it off, which is the default. "+
			"Vector's loki sink pushes here and each batch is forwarded to dagweave under this connector's "+
			"enrolled identity, so no cluster ever writes to a log tenant it cannot prove.")
	flag.StringVar(&identitySecret, "identity-secret", auth.DefaultIdentitySecret,
		"Name of the Secret the connector creates in the enrolment Secret's namespace to keep its keypair and "+
			"enrolled id. The enrolment Secret is only ever read, so a secret tool that owns it cannot wipe the identity.")
	// Production JSON at info unless the chart's logLevel or logFormat say otherwise.
	// Stack traces only on a panic, because every retried enrolment logs at error.
	opts := zap.Options{
		StacktraceLevel: zapcore.PanicLevel,
		TimeEncoder:     zapcore.ISO8601TimeEncoder,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	// Logs go to stderr as before and to a bounded tail dagweave can ask for; see package selflog.
	logTail := selflog.New(selflog.DefaultMaxLines, selflog.DefaultMaxBytes)
	opts.DestWriter = io.MultiWriter(os.Stderr, logTail)
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	if limit := goMemLimit(os.Getenv("GOMEMLIMIT"), os.Getenv("MEMORY_LIMIT")); limit > 0 {
		debug.SetMemoryLimit(limit)
		setupLog.Info("Go soft memory limit set from the container limit", "bytes", limit)
	}

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	if err := engine.Run(ctrl.SetupSignalHandler(), ctrl.GetConfigOrDie(), engine.Options{
		Namespace:             os.Getenv("POD_NAMESPACE"),
		PodName:               os.Getenv("POD_NAME"),
		TargetNamespaces:      splitNamespaces(targetNamespaces),
		RunIdentityNamespaces: splitNamespaces(runIdentityNamespaces),
		OTLPAddr:              otlpAddr,
		LogForwardAddr:        logForwardAddr,
		IdentitySecret:        identitySecret,
		AdoptedRunLogs:        os.Getenv("ADOPTED_RUN_LOGS") == "true",
		ArgoServerURL:         os.Getenv("ARGO_SERVER_URL"),
		ArgoServerCAFile:      os.Getenv("ARGO_SERVER_CA_FILE"),
		ArgoServerToken:       os.Getenv("ARGO_SERVER_TOKEN"),
		Version:               version,
		// Self-update is opt-in and needs the connector's own Deployment identity,
		// supplied by the chart via the downward API (POD_NAMESPACE) and a static env
		// (DEPLOYMENT_NAME).
		DeploymentName: os.Getenv("DEPLOYMENT_NAME"),
		Logs:           logTail,
		LeaderElection: enableLeaderElection,
		ProbeAddr:      probeAddr,
		Metrics:        metricsServerOptions,
		WebhookServer:  webhookServer,
	}); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
