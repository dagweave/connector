// Package runidentity builds the identity a workflow runs as: a ServiceAccount,
// a Role rendered from one of the operator's own permission templates, and a
// RoleBinding joining them. dagweave picks a template id and fills in its
// parameters; it never sends a manifest and the proto has no field for one.
//
// Kubernetes refuses to let a subject create a Role granting permissions it does
// not itself hold, so the chart binds the connector the union of every enabled
// template, standing and not per-run. That union is the ceiling: an id off the
// menu is refused here, and a rule the connector does not hold is refused by the
// API server.
package runidentity

import (
	"fmt"
	"slices"
	"strings"

	rbacv1 "k8s.io/api/rbac/v1"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

// Labels the connector stamps on every object it creates, so an operator can
// find and reap them with kubectl alone when dagweave is unreachable.
const (
	LabelOwner  = "dagweave.io/owner"
	LabelRunID  = "dagweave.io/run-id"
	LabelSASpec = "dagweave.io/sa-spec"
	// AnnotationExpiresAt is an absolute RFC3339 timestamp the sweep reaps orphans past.
	AnnotationExpiresAt = "dagweave.io/expires-at"
	// OwnerValue is what LabelOwner carries. Its presence is the whole selector; the value is for a human reading it.
	OwnerValue = "dagweave"
)

// nameScopableVerbs are the only verbs resourceNames actually restricts. RBAC
// matches nothing for list and watch, so a rule pairing them with names grants
// zero and fails at run time with no explanation.
var nameScopableVerbs = map[string]bool{
	verbGet: true, "update": true, "patch": true, "delete": true,
}

// verbGet is spelled often enough here and in the refusal text to be worth naming.
const verbGet = "get"

// Menu is the operator's permission templates, indexed by id.
type Menu map[string]connectorv1alpha1.PermissionTemplate

// NewMenu indexes a ConnectorConfig's templates. A duplicate id is an operator
// mistake and is refused outright instead of being resolved arbitrarily.
func NewMenu(templates []connectorv1alpha1.PermissionTemplate) (Menu, error) {
	m := Menu{}
	for _, t := range templates {
		if _, dup := m[t.ID]; dup {
			return nil, fmt.Errorf("permission template %q is declared twice in ConnectorConfig.spec.runIdentity.templates", t.ID)
		}
		if err := validateTemplate(t); err != nil {
			return nil, err
		}
		m[t.ID] = t
	}
	return m, nil
}

// IDs returns the menu's template ids in a stable order.
func (m Menu) IDs() []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// Render turns a template id and the answers to its form into PolicyRules. An id
// this connector does not hold is refused by name: dagweave must not be able to
// ask for something off the menu, and the operator needs to see which id it was.
func (m Menu) Render(templateID string, params map[string]string) ([]rbacv1.PolicyRule, error) {
	t, ok := m[templateID]
	if !ok {
		return nil, fmt.Errorf("permission template %q is not on this cluster's menu (available: %s); "+
			"the menu is ConnectorConfig.spec.runIdentity.templates, which your Helm values set",
			templateID, strings.Join(m.IDs(), ", "))
	}
	for _, p := range t.Params {
		if p.Required && strings.TrimSpace(params[p.Name]) == "" {
			return nil, fmt.Errorf("permission template %q requires a value for %q", templateID, p.Name)
		}
	}
	// Only declared parameters substitute, so a value dagweave invents reaches nothing.
	subs := map[string]string{}
	for _, p := range t.Params {
		subs["${"+p.Name+"}"] = params[p.Name]
	}

	out := make([]rbacv1.PolicyRule, 0, len(t.Rules))
	for _, rule := range t.Rules {
		out = append(out, rbacv1.PolicyRule{
			APIGroups:       substituteAll(rule.APIGroups, subs),
			Resources:       substituteAll(rule.Resources, subs),
			ResourceNames:   substituteAll(rule.ResourceNames, subs),
			NonResourceURLs: substituteAll(rule.NonResourceURLs, subs),
			Verbs:           append([]string(nil), rule.Verbs...),
		})
	}
	return out, nil
}

// Describe renders the rules one line each, for the audit trail dagweave keeps.
// A failed run's permissions are gone by the time anyone investigates.
func Describe(rules []rbacv1.PolicyRule) []string {
	out := make([]string, 0, len(rules))
	for _, r := range rules {
		line := fmt.Sprintf("apiGroups=%s resources=%s verbs=%s",
			joinOrAny(r.APIGroups), joinOrAny(r.Resources), joinOrAny(r.Verbs))
		if len(r.ResourceNames) > 0 {
			line += " resourceNames=" + strings.Join(r.ResourceNames, ",")
		}
		if len(r.NonResourceURLs) > 0 {
			line += " nonResourceURLs=" + strings.Join(r.NonResourceURLs, ",")
		}
		out = append(out, line)
	}
	return out
}

// validateTemplate refuses the shapes that look like they grant something and do
// not. Catching them at config load beats a workflow failing on a permission the
// operator believes they granted.
func validateTemplate(t connectorv1alpha1.PermissionTemplate) error {
	declared := map[string]bool{}
	for _, p := range t.Params {
		if p.Name == "" {
			return fmt.Errorf("permission template %q has a parameter with no name", t.ID)
		}
		declared[p.Name] = true
	}
	for i, rule := range t.Rules {
		if len(rule.Verbs) == 0 {
			return fmt.Errorf("permission template %q rule %d has no verbs", t.ID, i)
		}
		if err := checkNameScoping(t.ID, i, rule); err != nil {
			return err
		}
		for _, ref := range placeholdersIn(rule) {
			if !declared[ref] {
				return fmt.Errorf("permission template %q rule %d references ${%s}, which it does not declare as a parameter", t.ID, i, ref)
			}
		}
	}
	return nil
}

// checkNameScoping refuses a rule whose verbs resourceNames cannot restrict; see nameScopableVerbs.
func checkNameScoping(id string, i int, rule rbacv1.PolicyRule) error {
	if len(rule.ResourceNames) == 0 {
		return nil
	}
	for _, v := range rule.Verbs {
		if v == "*" || !nameScopableVerbs[v] {
			return fmt.Errorf("permission template %q rule %d scopes by resourceNames but asks for %q; "+
				"Kubernetes only restricts "+verbGet+", update, patch and delete by name, so this rule would grant nothing",
				id, i, v)
		}
	}
	return nil
}

// placeholdersIn collects every ${name} a rule mentions.
func placeholdersIn(rule rbacv1.PolicyRule) []string {
	out := []string{}
	for _, group := range [][]string{rule.APIGroups, rule.Resources, rule.ResourceNames, rule.NonResourceURLs, rule.Verbs} {
		for _, s := range group {
			rest := s
			for {
				open := strings.Index(rest, "${")
				if open < 0 {
					break
				}
				end := strings.Index(rest[open:], "}")
				if end < 0 {
					break
				}
				out = append(out, rest[open+2:open+end])
				rest = rest[open+end+1:]
			}
		}
	}
	return out
}

func substituteAll(in []string, subs map[string]string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		for k, v := range subs {
			s = strings.ReplaceAll(s, k, v)
		}
		out = append(out, s)
	}
	return out
}

func joinOrAny(in []string) string {
	if len(in) == 0 {
		return "*"
	}
	return strings.Join(in, ",")
}
