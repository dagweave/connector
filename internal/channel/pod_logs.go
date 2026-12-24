package channel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/features"
)

// podLogsFeature is not an ArgoConnection toggle: it follows the logs feature,
// whose Role carries the pods/log grant, and it needs a reader on the Runner.
const podLogsFeature = "podLogs"

const (
	// defaultPodLogBytes is what a command that names no limit gets.
	defaultPodLogBytes = 1 << 20
	// maxPodLogBytes bounds a reply that travels up the shared status stream, well under dagweave's read limit.
	maxPodLogBytes = 8 << 20
	// mainContainer is the step's own output in an Argo pod.
	mainContainer = "main"
)

// PodLogReader opens one container's log. The Kubernetes implementation is the
// same call `kubectl logs` and argo-server make.
type PodLogReader interface {
	Stream(ctx context.Context, namespace, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error)
}

// ClientsetPodLogs reads pod logs through the Kubernetes API.
type ClientsetPodLogs struct{ Clientset kubernetes.Interface }

// Stream implements PodLogReader.
func (c ClientsetPodLogs) Stream(ctx context.Context, namespace, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	return c.Clientset.CoreV1().Pods(namespace).GetLogs(pod, opts).Stream(ctx)
}

// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get

// reportPodLogs answers GetPodLogs. Like GetPodEvents it is a read, so a refusal
// comes back as the result's error.
func (r *Runner) reportPodLogs(ctx context.Context, cmd *connectorv1.Command, g *connectorv1.GetPodLogs, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result, err := r.readPodLogs(ctx, g)
	if err != nil {
		log.Error(err, "get pod logs failed", "commandID", cmd.GetCommandId())
		result = &connectorv1.PodLogsResult{Error: err.Error()}
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), PodLogsResult: result})
}

func (r *Runner) readPodLogs(ctx context.Context, g *connectorv1.GetPodLogs) (*connectorv1.PodLogsResult, error) {
	ns, pod := g.GetTarget().GetNamespace(), g.GetPodName()
	if ns == "" || pod == "" {
		return nil, fmt.Errorf("pod logs need a namespace and a pod name")
	}
	if r.PodLogs == nil || r.Executor == nil {
		return nil, fmt.Errorf("pod logs are not available on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, g.GetTarget())
	if err != nil {
		return nil, err
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Logs) {
		return nil, fmt.Errorf("logs feature disabled for namespace %q; refusing to read pod logs", ns)
	}
	containers := g.GetContainers()
	if len(containers) == 0 {
		containers = []string{mainContainer}
	}
	limit := g.GetMaxBytes()
	if limit <= 0 {
		limit = defaultPodLogBytes
	}
	limit = min(limit, maxPodLogBytes)

	var out bytes.Buffer
	var firstErr error
	truncated, gone := false, 0
	for _, c := range containers {
		opts := &corev1.PodLogOptions{Container: c}
		if t := g.GetTailLines(); t > 0 {
			opts.TailLines = &t
		}
		rc, err := r.PodLogs.Stream(ctx, ns, pod, opts)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return &connectorv1.PodLogsResult{NotFound: true}, nil
			}
			// A container the pod lacks (init without an input artifact) or has not started is skipped when others answer.
			if firstErr == nil {
				firstErr = err
			}
			gone++
			continue
		}
		text, cut, err := readTail(rc, limit)
		_ = rc.Close()
		if err != nil {
			return nil, fmt.Errorf("read log of container %s: %w", c, err)
		}
		truncated = truncated || cut
		out.Write(prefixLines(text, c, len(containers) > 1))
	}
	if gone == len(containers) {
		return nil, fmt.Errorf("read pod log: %w", firstErr)
	}
	content := out.Bytes()
	if int64(len(content)) > limit {
		content, truncated = content[int64(len(content))-limit:], true
	}
	return &connectorv1.PodLogsResult{Content: content, Truncated: truncated}, nil
}

// readTail reads r to its end and keeps the last limit bytes, so a log longer than
// the reply holds its newest lines. cut says the start was dropped.
func readTail(r io.Reader, limit int64) ([]byte, bool, error) {
	var buf []byte
	cut := false
	chunk := make([]byte, 32<<10)
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if int64(len(buf)) > 2*limit {
			buf, cut = append(buf[:0], buf[int64(len(buf))-limit:]...), true
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false, err
		}
	}
	if int64(len(buf)) > limit {
		buf, cut = buf[int64(len(buf))-limit:], true
	}
	if cut {
		// Drop the line the cut went through.
		if i := bytes.IndexByte(buf, '\n'); i >= 0 {
			buf = buf[i+1:]
		}
	}
	return buf, cut, nil
}

// prefixLines tags each line with its container when several are read together.
func prefixLines(text []byte, container string, on bool) []byte {
	if !on || len(text) == 0 {
		return text
	}
	var b bytes.Buffer
	for line := range bytes.SplitAfterSeq(text, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		b.WriteString("[" + container + "] ")
		b.Write(line)
	}
	return b.Bytes()
}
