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

package status

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
	metricsfake "k8s.io/metrics/pkg/client/clientset/versioned/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// A step that peaks at 900Mi and ends at 100Mi has to report both: the last
// sample as usage and the largest as peak. Sized from the last sample alone, the
// step would be OOM-killed on its next run.
func TestCarryUsageKeepsTheLargestOfEverySample(t *testing.T) {
	samples := []corev1.ResourceList{
		{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("921600Ki")},
		{corev1.ResourceCPU: resource.MustParse("400m"), corev1.ResourceMemory: resource.MustParse("300Mi")},
		{corev1.ResourceCPU: resource.MustParse("20m"), corev1.ResourceMemory: resource.MustParse("100Mi")},
	}
	current := 0
	mc := metricsfake.NewSimpleClientset()
	mc.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &metricsv1beta1.PodMetrics{Containers: []metricsv1beta1.ContainerMetrics{
			{Name: mainContainerName, Usage: samples[current]},
		}}, nil
	})
	w := &Watcher{Metrics: mc}
	w.init()

	const key = "argo/train"
	pods := map[string]string{"train-pod": "train-node"}
	for current = range samples {
		fresh := applyPodUsage(context.Background(), mc, "argo", nil, pods)
		w.carryUsage(key, fresh)
	}
	// The completion reconcile: the pod is gone, so only its spec is read.
	got := w.carryUsage(key, map[string]*connectorv1.NodeResources{
		"train-node": {Requests: &connectorv1.ResourceQuantities{Memory: "1Gi"}},
	})["train-node"]

	if got.GetUsage().GetMemory() != "100Mi" || got.GetUsage().GetCpu() != "20m" {
		t.Errorf("usage = %v, want the last sample, 20m and 100Mi", got.GetUsage())
	}
	// cpu and memory peaked on different reads, and each keeps its own.
	if got.GetPeak().GetMemory() != "900Mi" || got.GetPeak().GetCpu() != "400m" {
		t.Errorf("peak = %v, want 400m cpu and 900Mi memory", got.GetPeak())
	}
	if got.GetRequests().GetMemory() != "1Gi" {
		t.Errorf("requests = %v, want the spec's 1Gi left alone", got.GetRequests())
	}
}

// A unit metrics-server did not use on the first read still compares by value.
func TestMaxQuantitiesComparesAcrossUnits(t *testing.T) {
	got := maxQuantities(
		&connectorv1.ResourceQuantities{Cpu: "1302363n", Memory: "19208Ki"},
		&connectorv1.ResourceQuantities{Cpu: "1m", Memory: "18Mi"},
	)
	if got.GetCpu() != "1302363n" || got.GetMemory() != "19208Ki" {
		t.Errorf("maxQuantities = %v, want 1302363n and 19208Ki", got)
	}
	if got := maxQuantities(nil, &connectorv1.ResourceQuantities{Memory: "5Mi"}); got.GetMemory() != "5Mi" || got.GetCpu() != "" {
		t.Errorf("maxQuantities from nothing = %v, want the sample itself", got)
	}
}
