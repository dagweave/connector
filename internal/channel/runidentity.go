// The connector half of run identity. dagweave names a template id and fills in
// its parameters; everything about what that template contains, which ids exist,
// and whether the feature is on at all belongs to the operator. So the answer to
// a command asking for something off the menu is a refusal with the id in it,
// never a quiet substitution.
package channel

import (
	"context"
	"fmt"
	"maps"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/features"
	"github.com/dagweave/connector/internal/runidentity"
)

// reportEnsureRunIdentity builds the identity a run executes as and acks it
// correlated by command_id. dagweave blocks its dispatch on this: a Workflow
// naming a ServiceAccount that does not exist yet is rejected at admission, so a
// failure has to come back as a result rather than a dropped command.
func (r *Runner) reportEnsureRunIdentity(ctx context.Context, cmd *connectorv1.Command, m *connectorv1.EnsureRunIdentity, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.RunIdentityResult{Name: m.GetName(), Namespace: m.GetTarget().GetNamespace()}

	rules, err := r.renderRunIdentity(ctx, m)
	if err == nil {
		err = r.Identities.Ensure(ctx, runidentity.Request{
			Namespace: m.GetTarget().GetNamespace(),
			Name:      m.GetName(),
			Rules:     rules,
			Labels:    runIdentityLabels(m),
			ExpiresAt: expiryOf(m.GetTtlSeconds()),
		})
	}
	if err != nil {
		log.Error(err, "ensure run identity failed", "commandID", cmd.GetCommandId(), "name", m.GetName())
		result.Error = err.Error()
	} else {
		result.Ok = true
		result.ServiceAccountName = m.GetName()
		result.RenderedRules = runidentity.Describe(rules)
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), RunIdentityResult: result})
}

// reportReleaseRunIdentity deletes an identity by name and acks it. Ownership
// references already remove it when the Workflow goes; this is the explicit path.
func (r *Runner) reportReleaseRunIdentity(ctx context.Context, cmd *connectorv1.Command, m *connectorv1.ReleaseRunIdentity, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.RunIdentityResult{Name: m.GetName(), Namespace: m.GetTarget().GetNamespace()}
	if r.Identities == nil {
		result.Error = "run identity is not enabled on this connector"
	} else if err := r.Identities.Release(ctx, m.GetTarget().GetNamespace(), m.GetName()); err != nil {
		log.Error(err, "release run identity failed", "commandID", cmd.GetCommandId(), "name", m.GetName())
		result.Error = err.Error()
	} else {
		result.Ok = true
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), RunIdentityResult: result})
}

// adoptRunIdentity makes the freshly submitted Workflow the owner of the identity
// built for it. A miss is logged and left to the sweep, which finds the same pair
// by their shared run-id label and repairs it on the next pass.
func (r *Runner) adoptRunIdentity(ctx context.Context, cmd *connectorv1.Command, res executor.Result, derr error) {
	sw := cmd.GetSubmitWorkflow()
	if r.Identities == nil || sw == nil || derr != nil || res.UID == "" {
		return
	}
	name := sw.GetRunIdentityName()
	if name == "" {
		return
	}
	owner := metav1.OwnerReference{
		APIVersion: argo.GroupVersion.String(),
		Kind:       res.Kind,
		Name:       res.Name,
		UID:        types.UID(res.UID),
	}
	if err := r.Identities.Adopt(ctx, res.Namespace, name, owner, res.Namespace); err != nil {
		logf.FromContext(ctx).WithName("channel").Error(err, "adopt run identity onto its workflow",
			"commandID", cmd.GetCommandId(), "name", name)
	}
}

// renderRunIdentity checks the three operator-owned gates in turn and then
// renders the rules: the feature toggle on the ArgoConnection serving the target,
// a non-empty spec.namespaces on it, and the template id being on the menu.
func (r *Runner) renderRunIdentity(ctx context.Context, m *connectorv1.EnsureRunIdentity) ([]rbacv1.PolicyRule, error) {
	if r.Identities == nil {
		return nil, fmt.Errorf("run identity is not enabled on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, m.GetTarget())
	if err != nil {
		return nil, fmt.Errorf("run identity: %w", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.RunIdentity) {
		return nil, fmt.Errorf("run identity: the runIdentity feature is off for argo instance %q",
			conn.Spec.ArgoInstanceID)
	}
	// An unset spec.namespaces serves every namespace in the cluster, so "bounded by the operator's list" would be bounded by nothing.
	if len(conn.Spec.Namespaces) == 0 {
		return nil, fmt.Errorf("run identity: ArgoConnection %q serves every namespace because spec.namespaces is empty; "+
			"list the namespaces workflows may run in before enabling run identity", conn.Name)
	}
	menu, err := r.runIdentityMenu(ctx)
	if err != nil {
		return nil, err
	}
	return menu.Render(m.GetTemplateId(), m.GetParams())
}

// runIdentityMenu reads the operator's permission templates off the singleton config.
func (r *Runner) runIdentityMenu(ctx context.Context) (runidentity.Menu, error) {
	cfg, err := r.loadConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("run identity: %w", err)
	}
	return runidentity.NewMenu(cfg.Spec.RunIdentity.Templates)
}

// runIdentityLabels merges dagweave's labels under the connector's own, which win.
// The connector's are what an operator selects on when dagweave is unreachable,
// so a command must not be able to shift them.
func runIdentityLabels(m *connectorv1.EnsureRunIdentity) map[string]string {
	out := map[string]string{}
	maps.Copy(out, m.GetLabels())
	out[runidentity.LabelOwner] = runidentity.OwnerValue
	if id := m.GetRunId(); id != "" {
		out[runidentity.LabelRunID] = id
	}
	return out
}

// expiryOf turns a relative TTL into the absolute deadline the sweep reads off the object.
func expiryOf(ttlSeconds int64) time.Time {
	if ttlSeconds <= 0 {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(ttlSeconds) * time.Second)
}

// reportedMenu is what dagweave's builder may offer: ids, labels and parameter
// names, never the PolicyRules those render to. A stock install has no templates
// and reports nothing, which leaves the builder with nothing to pick.
func (r *Runner) reportedMenu(ctx context.Context) []*connectorv1.RunIdentityTemplate {
	cfg, err := r.loadConfig(ctx)
	if err != nil {
		return nil
	}
	// A menu that does not validate is reported as empty rather than half, so a
	// bad Helm value cannot leave the builder offering a template nothing renders.
	if _, err := runidentity.NewMenu(cfg.Spec.RunIdentity.Templates); err != nil {
		logf.FromContext(ctx).WithName("channel").Error(err, "the permission menu in ConnectorConfig is not usable; reporting none")
		return nil
	}
	out := make([]*connectorv1.RunIdentityTemplate, 0, len(cfg.Spec.RunIdentity.Templates))
	for _, t := range cfg.Spec.RunIdentity.Templates {
		tpl := &connectorv1.RunIdentityTemplate{Id: t.ID, Label: t.Label}
		for _, p := range t.Params {
			tpl.Params = append(tpl.Params, &connectorv1.RunIdentityTemplateParam{
				Name: p.Name, Label: p.Label, Required: p.Required,
			})
		}
		out = append(out, tpl)
	}
	return out
}
