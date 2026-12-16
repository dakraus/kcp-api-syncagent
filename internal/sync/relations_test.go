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
	"slices"
	"testing"

	"go.uber.org/zap"

	"github.com/kcp-dev/api-syncagent/internal/sync/relindex"
	syncagentv1alpha1 "github.com/kcp-dev/api-syncagent/sdk/apis/syncagent/v1alpha1"

	"github.com/kcp-dev/logicalcluster/v3"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"
)

func newPrimaryObject(namespace, name string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("example.com/v1")
	obj.SetKind("Queue")
	obj.SetNamespace(namespace)
	obj.SetName(name)

	return obj
}

func TestRelationTraceRecordsNames(t *testing.T) {
	const clusterName = logicalcluster.Name("ws-a")

	// The related Secret exists for neither primary; its names must be traced nonetheless, so
	// that its later creation maps back to the primary object.
	remote := syncSide{clusterName: clusterName, client: buildFakeClient(), object: newPrimaryObject("default", "queue-a")}
	local := syncSide{client: buildFakeClient(), object: newPrimaryObject("synced-default", "queue-a-copy")}

	relRes := syncagentv1alpha1.RelatedResourceSpec{
		Identifier: "credentials",
		Origin:     syncagentv1alpha1.RelatedResourceOriginKcp,
		Kind:       "Secret",
		Object: syncagentv1alpha1.RelatedResourceObject{
			RelatedResourceObjectSpec: syncagentv1alpha1.RelatedResourceObjectSpec{
				Template: &syncagentv1alpha1.TemplateExpression{Template: "{{ .Object.metadata.name }}-creds"},
			},
		},
	}

	trace := &relationTrace{}

	resolved, err := resolveRelatedResourceObjectsTraced(t.Context(), zap.NewNop().Sugar(), remote, local, relRes, trace)
	if err != nil {
		t.Fatalf("Failed to resolve related objects: %v", err)
	}

	if len(resolved) != 0 {
		t.Fatalf("Expected no resolved objects, got %d.", len(resolved))
	}

	expectedOrigin := []types.NamespacedName{{Namespace: "default", Name: "queue-a-creds"}}
	if !slices.Equal(trace.originNames, expectedOrigin) {
		t.Errorf("Expected origin names %v, got %v.", expectedOrigin, trace.originNames)
	}

	expectedDest := []types.NamespacedName{{Namespace: "synced-default", Name: "queue-a-copy-creds"}}
	if !slices.Equal(trace.destNames, expectedDest) {
		t.Errorf("Expected destination names %v, got %v.", expectedDest, trace.destNames)
	}

	if len(trace.originSelectors) != 0 {
		t.Errorf("Expected no selectors, got %v.", trace.originSelectors)
	}
}

func TestRelationTraceRecordsSelectors(t *testing.T) {
	matching := newUnstructured(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "match", Labels: map[string]string{"queue": "queue-a"}},
	})

	remote := syncSide{clusterName: "ws-a", client: buildFakeClient(matching), object: newPrimaryObject("default", "queue-a")}
	local := syncSide{client: buildFakeClient(), object: newPrimaryObject("synced-default", "queue-a-copy")}

	relRes := syncagentv1alpha1.RelatedResourceSpec{
		Identifier: "credentials",
		Origin:     syncagentv1alpha1.RelatedResourceOriginKcp,
		Kind:       "Secret",
		Object: syncagentv1alpha1.RelatedResourceObject{
			RelatedResourceObjectSpec: syncagentv1alpha1.RelatedResourceObjectSpec{
				Selector: &syncagentv1alpha1.RelatedResourceObjectSelector{
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"queue": "{{ .RemoteObject.metadata.name }}"},
					},
					Rewrite: syncagentv1alpha1.RelatedResourceSelectorRewrite{
						Template: &syncagentv1alpha1.TemplateExpression{Template: "{{ .Value }}-copy"},
					},
				},
			},
		},
	}

	trace := &relationTrace{}

	resolved, err := resolveRelatedResourceObjectsTraced(t.Context(), zap.NewNop().Sugar(), remote, local, relRes, trace)
	if err != nil {
		t.Fatalf("Failed to resolve related objects: %v", err)
	}

	if len(resolved) != 1 {
		t.Fatalf("Expected 1 resolved object, got %d.", len(resolved))
	}

	if len(trace.originSelectors) != 1 {
		t.Fatalf("Expected 1 selector, got %v.", trace.originSelectors)
	}

	sel := trace.originSelectors[0]
	if sel.Namespace != "default" {
		t.Errorf("Expected selector in namespace default, got %q.", sel.Namespace)
	}

	if !sel.Selector.Matches(labels.Set{"queue": "queue-a"}) {
		t.Errorf("Expected selector %v to match the primary's related objects.", sel.Selector)
	}

	if sel.Selector.Matches(labels.Set{"queue": "queue-b"}) {
		t.Errorf("Expected selector %v not to match other primaries' related objects.", sel.Selector)
	}

	expectedDest := []types.NamespacedName{{Namespace: "synced-default", Name: "match-copy"}}
	if !slices.Equal(trace.destNames, expectedDest) {
		t.Errorf("Expected destination names %v, got %v.", expectedDest, trace.destNames)
	}
}

func TestRelationTraceNamespaceSelectorMatchesAnyNamespace(t *testing.T) {
	ns := newUnstructured(&corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{"team": "a"}},
	})

	remote := syncSide{clusterName: "ws-a", client: buildFakeClient(ns), object: newPrimaryObject("default", "queue-a")}
	local := syncSide{client: buildFakeClient(), object: newPrimaryObject("synced-default", "queue-a-copy")}

	relRes := syncagentv1alpha1.RelatedResourceSpec{
		Identifier: "credentials",
		Origin:     syncagentv1alpha1.RelatedResourceOriginKcp,
		Kind:       "Secret",
		Object: syncagentv1alpha1.RelatedResourceObject{
			RelatedResourceObjectSpec: syncagentv1alpha1.RelatedResourceObjectSpec{
				Template: &syncagentv1alpha1.TemplateExpression{Template: "creds"},
			},
			Namespace: &syncagentv1alpha1.RelatedResourceObjectSpec{
				Selector: &syncagentv1alpha1.RelatedResourceObjectSelector{
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
					Rewrite: syncagentv1alpha1.RelatedResourceSelectorRewrite{
						Template: &syncagentv1alpha1.TemplateExpression{Template: "copy-{{ .Value }}"},
					},
				},
			},
		},
	}

	trace := &relationTrace{}

	if _, err := resolveRelatedResourceObjectsTraced(t.Context(), zap.NewNop().Sugar(), remote, local, relRes, trace); err != nil {
		t.Fatalf("Failed to resolve related objects: %v", err)
	}

	expectedOrigin := []types.NamespacedName{{Namespace: relindex.AnyNamespace, Name: "creds"}}
	if !slices.Equal(trace.originNames, expectedOrigin) {
		t.Errorf("Expected origin names %v, got %v.", expectedOrigin, trace.originNames)
	}

	expectedDest := []types.NamespacedName{{Namespace: "copy-team-a", Name: "creds"}}
	if !slices.Equal(trace.destNames, expectedDest) {
		t.Errorf("Expected destination names %v, got %v.", expectedDest, trace.destNames)
	}
}

func TestNilRelationTraceIsSafe(t *testing.T) {
	var trace *relationTrace

	trace.matchAnyNamespace()
	trace.addOrigin("a", "b")
	trace.addDestination("a", "b")
	trace.addOriginSelector("a", labels.Everything())
}

func TestNewRelationTrace(t *testing.T) {
	byRelationship := syncagentv1alpha1.RelatedResourceSpec{
		Watch: &syncagentv1alpha1.RelatedResourceWatch{ByRelationship: &syncagentv1alpha1.RelatedResourceWatchByRelationship{}},
	}
	byOwner := syncagentv1alpha1.RelatedResourceSpec{
		Watch: &syncagentv1alpha1.RelatedResourceWatch{ByOwner: &syncagentv1alpha1.RelatedResourceWatchByOwner{}},
	}
	unwatched := syncagentv1alpha1.RelatedResourceSpec{}

	withIndex := &ResourceSyncer{relationIndex: relindex.New()}
	withoutIndex := &ResourceSyncer{}

	if withIndex.newRelationTrace(byRelationship) == nil {
		t.Error("Expected a trace for a byRelationship watch.")
	}

	if withIndex.newRelationTrace(byOwner) != nil {
		t.Error("Expected no trace for a byOwner watch.")
	}

	if withIndex.newRelationTrace(unwatched) != nil {
		t.Error("Expected no trace without a watch.")
	}

	if withoutIndex.newRelationTrace(byRelationship) != nil {
		t.Error("Expected no trace without an index.")
	}
}

func TestIndexRelations(t *testing.T) {
	const clusterName = logicalcluster.Name("ws-a")

	widgets := schema.GroupResource{Group: "example.com", Resource: "widgets"}
	remoteWidgets := schema.GroupResource{Group: "remote.example.com", Resource: "widgets"}

	testcases := []struct {
		name          string
		origin        syncagentv1alpha1.RelatedResourceOrigin
		expectedKcp   relindex.Scope
		expectedLocal relindex.Scope
	}{
		{
			name:          "origin kcp",
			origin:        syncagentv1alpha1.RelatedResourceOriginKcp,
			expectedKcp:   relindex.Scope{Side: relindex.SideKcp, GroupResource: widgets, Cluster: string(clusterName)},
			expectedLocal: relindex.Scope{Side: relindex.SideService, GroupResource: remoteWidgets},
		},
		{
			name:          "origin service",
			origin:        syncagentv1alpha1.RelatedResourceOriginService,
			expectedKcp:   relindex.Scope{Side: relindex.SideKcp, GroupResource: remoteWidgets, Cluster: string(clusterName)},
			expectedLocal: relindex.Scope{Side: relindex.SideService, GroupResource: widgets},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			index := relindex.New()
			syncer := &ResourceSyncer{relationIndex: index}

			relRes := syncagentv1alpha1.RelatedResourceSpec{
				Identifier: "widget",
				Origin:     tc.origin,
				Group:      "example.com",
				Version:    "v1",
				Resource:   "widgets",
				Projection: &syncagentv1alpha1.RelatedResourceProjection{Group: "remote.example.com"},
			}

			remote := syncSide{clusterName: clusterName, object: newPrimaryObject("default", "queue-a")}

			trace := &relationTrace{}
			trace.addOrigin("origin-ns", "origin-name")
			trace.addDestination("dest-ns", "dest-name")

			syncer.indexRelations(remote, relRes, trace)

			expected := []mcreconcile.Request{PrimaryRequest(clusterName, "default", "queue-a")}

			originScope, destScope := tc.expectedKcp, tc.expectedLocal
			if tc.origin == syncagentv1alpha1.RelatedResourceOriginService {
				originScope, destScope = tc.expectedLocal, tc.expectedKcp
			}

			if found := index.Lookup(originScope, "origin-ns", "origin-name", nil); !slices.Equal(found, expected) {
				t.Errorf("Expected origin object to map to %v, got %v.", expected, found)
			}

			if found := index.Lookup(destScope, "dest-ns", "dest-name", nil); !slices.Equal(found, expected) {
				t.Errorf("Expected destination object to map to %v, got %v.", expected, found)
			}

			// names are not mixed up between sides
			if found := index.Lookup(destScope, "origin-ns", "origin-name", nil); len(found) != 0 {
				t.Errorf("Expected origin name not to be found on destination side, got %v.", found)
			}

			// a nil trace leaves the index untouched
			syncer.indexRelations(remote, relRes, nil)
			if found := index.Lookup(originScope, "origin-ns", "origin-name", nil); len(found) != 1 {
				t.Errorf("Expected nil trace not to modify the index, got %v.", found)
			}
		})
	}
}
