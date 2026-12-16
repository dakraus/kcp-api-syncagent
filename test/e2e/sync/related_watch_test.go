//go:build e2e

/*
Copyright 2026 The KCP Authors.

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

package sync

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"

	syncagentv1alpha1 "github.com/kcp-dev/api-syncagent/sdk/apis/syncagent/v1alpha1"
	crds "github.com/kcp-dev/api-syncagent/test/crds/example/v1"
	"github.com/kcp-dev/api-syncagent/test/utils"

	"github.com/kcp-dev/logicalcluster/v3"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrlruntime "sigs.k8s.io/controller-runtime"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// TestWatchRelatedResourceByRelationship verifies that the byRelationship watch maps changes on
// related objects back to their primary objects, without the related objects carrying any owner
// references or labels. It covers both watched sides (kcp for the spec, the service cluster for
// the status) and related objects that are only created after their primary object.
func TestWatchRelatedResourceByRelationship(t *testing.T) {
	const apiExportName = "kcp.example.com"

	ctrlruntime.SetLogger(logr.Discard())

	ctx := t.Context()
	orgKubconfig := utils.CreateOrganization(t, ctx, "related-watch-by-relationship", apiExportName)

	envtestKubeconfig, envtestClient, _ := utils.RunEnvtest(t, []string{
		"test/crds/crontab.yaml",
		"test/crds/crontabswithstatus.yaml",
	})

	prCronTabsWithStatus := &syncagentv1alpha1.PublishedResource{
		ObjectMeta: metav1.ObjectMeta{Name: "publish-crontabswithstatus"},
		Spec: syncagentv1alpha1.PublishedResourceSpec{
			Resource: syncagentv1alpha1.SourceResourceDescriptor{
				APIGroup: "example.com",
				Version:  "v1",
				Kind:     "CronTabWithStatus",
			},
			Projection:      &syncagentv1alpha1.ResourceProjection{Group: "kcp.example.com"},
			Synchronization: &syncagentv1alpha1.SynchronizationSpec{Enabled: false},
		},
	}
	if err := envtestClient.Create(ctx, prCronTabsWithStatus); err != nil {
		t.Fatalf("Failed to create CronTabWithStatus PublishedResource: %v", err)
	}

	// Each CronTab refers to its own related object by name; the related objects carry no
	// metadata that would link them to the CronTabs.
	prCrontabs := &syncagentv1alpha1.PublishedResource{
		ObjectMeta: metav1.ObjectMeta{Name: "publish-crontabs"},
		Spec: syncagentv1alpha1.PublishedResourceSpec{
			Resource: syncagentv1alpha1.SourceResourceDescriptor{
				APIGroup: "example.com",
				Version:  "v1",
				Kind:     "CronTab",
			},
			Naming:     &syncagentv1alpha1.ResourceNaming{Name: "{{ .Object.metadata.name }}", Namespace: "synced-{{ .Object.metadata.namespace }}"},
			Projection: &syncagentv1alpha1.ResourceProjection{Group: "kcp.example.com"},
			Related: []syncagentv1alpha1.RelatedResourceSpec{
				{
					Identifier:       "crontabwithstatus",
					Origin:           syncagentv1alpha1.RelatedResourceOriginKcp,
					Group:            "kcp.example.com",
					Version:          "v1",
					Resource:         "crontabswithstatus",
					Projection:       &syncagentv1alpha1.RelatedResourceProjection{Group: "example.com"},
					SyncStatus:       true,
					SyncStatusOrigin: syncagentv1alpha1.RelatedResourceOriginService,
					Watch: &syncagentv1alpha1.RelatedResourceWatch{
						ByRelationship: &syncagentv1alpha1.RelatedResourceWatchByRelationship{},
					},
					Object: syncagentv1alpha1.RelatedResourceObject{
						RelatedResourceObjectSpec: syncagentv1alpha1.RelatedResourceObjectSpec{
							Template: &syncagentv1alpha1.TemplateExpression{Template: "{{ .Object.metadata.name }}-related"},
						},
					},
				},
			},
		},
	}
	if err := envtestClient.Create(ctx, prCrontabs); err != nil {
		t.Fatalf("Failed to create CronTab PublishedResource: %v", err)
	}

	utils.RunAgent(ctx, t, "bob", orgKubconfig, envtestKubeconfig, apiExportName, "")

	kcpClusterClient := utils.GetKcpAdminClusterClient(t)
	teamClusterPath := logicalcluster.NewPath("root").Join("related-watch-by-relationship").Join("team-1")
	teamClient := kcpClusterClient.Cluster(teamClusterPath)

	utils.WaitForBoundAPI(t, ctx, teamClient, schema.GroupVersionKind{
		Group: apiExportName, Version: "v1", Kind: "CronTab",
	})
	utils.WaitForBoundAPI(t, ctx, teamClient, schema.GroupVersionKind{
		Group: apiExportName, Version: "v1", Kind: "CronTabWithStatus",
	})

	// Create the primary objects first, so that their related objects do not exist during the
	// first reconciliations; the agent must still remember the names it is looking for.
	for _, name := range []string{"crontab-a", "crontab-b"} {
		primary := utils.ToUnstructured(t, &crds.Crontab{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kcp.example.com/v1", Kind: "CronTab"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       crds.CrontabSpec{CronSpec: "* * *", Image: "ubuntu:latest"},
		})
		if err := teamClient.Create(ctx, primary); err != nil {
			t.Fatalf("Failed to create primary CronTab %s: %v", name, err)
		}
	}

	for _, name := range []string{"crontab-a", "crontab-b"} {
		waitForObject(t, ctx, envtestClient, makeCronTab(name, "synced-default"))
	}

	// Now that both primaries are fully synced and idle, the creation of a related object is the
	// only thing that can trigger a reconciliation.
	for _, name := range []string{"crontab-a-related", "crontab-b-related"} {
		kcpRelated := makeCronTabWithStatus(name, "default")
		kcpRelated.SetAPIVersion("kcp.example.com/v1")
		if err := unstructured.SetNestedField(kcpRelated.Object, "from-kcp-"+name, "spec", "cronSpec"); err != nil {
			t.Fatalf("Failed to set spec.cronSpec: %v", err)
		}
		if err := teamClient.Create(ctx, kcpRelated); err != nil {
			t.Fatalf("Failed to create related resource %s in kcp: %v", name, err)
		}
	}

	t.Log("Waiting for related objects created after their primaries to be synced…")
	for _, name := range []string{"crontab-a-related", "crontab-b-related"} {
		waitForCronSpec(t, ctx, envtestClient, name, "synced-default", "from-kcp-"+name)
	}

	// A status change on the service cluster copy must be mapped back to the right primary.
	t.Log("Updating status of crontab-a-related on the service cluster…")
	serviceRelated := makeCronTabWithStatus("crontab-a-related", "synced-default")
	if err := envtestClient.Get(ctx, types.NamespacedName{Name: "crontab-a-related", Namespace: "synced-default"}, serviceRelated); err != nil {
		t.Fatalf("Failed to get service-side related object: %v", err)
	}
	if err := unstructured.SetNestedField(serviceRelated.Object, "from-service-a", "status", "id"); err != nil {
		t.Fatalf("Failed to set status.id: %v", err)
	}
	if err := envtestClient.Status().Update(ctx, serviceRelated); err != nil {
		t.Fatalf("Failed to update service-side status: %v", err)
	}

	kcpRelated := makeCronTabWithStatus("crontab-a-related", "default")
	kcpRelated.SetAPIVersion("kcp.example.com/v1")
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, false, func(ctx context.Context) (bool, error) {
		if err := teamClient.Get(ctx, types.NamespacedName{Name: "crontab-a-related", Namespace: "default"}, kcpRelated); err != nil {
			return false, nil
		}
		id, _, _ := unstructured.NestedString(kcpRelated.Object, "status", "id")
		return id == "from-service-a", nil
	})
	if err != nil {
		t.Fatalf("Related resource status was not synchronized back to kcp: %v", err)
	}

	// A spec change in kcp must be mapped back to the right primary as well.
	t.Log("Updating spec of crontab-b-related in kcp…")
	kcpRelatedB := makeCronTabWithStatus("crontab-b-related", "default")
	kcpRelatedB.SetAPIVersion("kcp.example.com/v1")
	if err := teamClient.Get(ctx, types.NamespacedName{Name: "crontab-b-related", Namespace: "default"}, kcpRelatedB); err != nil {
		t.Fatalf("Failed to get kcp-side related object: %v", err)
	}
	if err := unstructured.SetNestedField(kcpRelatedB.Object, "updated-from-kcp", "spec", "cronSpec"); err != nil {
		t.Fatalf("Failed to update spec.cronSpec: %v", err)
	}
	if err := teamClient.Update(ctx, kcpRelatedB); err != nil {
		t.Fatalf("Failed to update kcp-side spec: %v", err)
	}

	waitForCronSpec(t, ctx, envtestClient, "crontab-b-related", "synced-default", "updated-from-kcp")

	// The other related object must be unaffected by all of this.
	serviceRelatedA := makeCronTabWithStatus("crontab-a-related", "synced-default")
	if err := envtestClient.Get(ctx, types.NamespacedName{Name: "crontab-a-related", Namespace: "synced-default"}, serviceRelatedA); err != nil {
		t.Fatalf("Failed to get service-side related object: %v", err)
	}
	if cronSpec, _, _ := unstructured.NestedString(serviceRelatedA.Object, "spec", "cronSpec"); cronSpec != "from-kcp-crontab-a-related" {
		t.Fatalf("Expected crontab-a-related to keep its spec, but got cronSpec=%q.", cronSpec)
	}
}

func makeCronTab(name, namespace string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("example.com/v1")
	obj.SetKind("CronTab")
	obj.SetName(name)
	obj.SetNamespace(namespace)

	return obj
}

func waitForObject(t *testing.T, ctx context.Context, client ctrlruntimeclient.Client, obj *unstructured.Unstructured) {
	t.Helper()

	key := ctrlruntimeclient.ObjectKeyFromObject(obj)

	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, false, func(ctx context.Context) (bool, error) {
		return client.Get(ctx, key, obj) == nil, nil
	})
	if err != nil {
		t.Fatalf("Object %s never appeared: %v", key, err)
	}
}

func waitForCronSpec(t *testing.T, ctx context.Context, client ctrlruntimeclient.Client, name, namespace, expected string) {
	t.Helper()

	obj := makeCronTabWithStatus(name, namespace)

	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, false, func(ctx context.Context) (bool, error) {
		if err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, obj); err != nil {
			return false, nil
		}
		cronSpec, _, _ := unstructured.NestedString(obj.Object, "spec", "cronSpec")
		return cronSpec == expected, nil
	})
	if err != nil {
		cronSpec, _, _ := unstructured.NestedString(obj.Object, "spec", "cronSpec")
		t.Fatalf("%s/%s did not get spec.cronSpec=%q (got %q): %v", namespace, name, expected, cronSpec, err)
	}
}
