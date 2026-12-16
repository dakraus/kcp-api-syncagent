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

package relindex

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"
)

var widgets = schema.GroupResource{Group: "example.com", Resource: "widgets"}

func primary(cluster, namespace, name string) mcreconcile.Request {
	return mcreconcile.Request{
		ClusterName: multicluster.ClusterName(cluster),
		Request: reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: namespace, Name: name},
		},
	}
}

func kcpScope(cluster string) Scope {
	return Scope{Side: SideKcp, GroupResource: widgets, Cluster: cluster}
}

func serviceScope() Scope {
	return Scope{Side: SideService, GroupResource: widgets}
}

func names(nn ...string) []types.NamespacedName {
	result := []types.NamespacedName{}
	for i := 0; i < len(nn); i += 2 {
		result = append(result, types.NamespacedName{Namespace: nn[i], Name: nn[i+1]})
	}

	return result
}

func mustSelector(t *testing.T, s string) labels.Selector {
	t.Helper()

	sel, err := labels.Parse(s)
	if err != nil {
		t.Fatalf("Failed to parse selector %q: %v", s, err)
	}

	return sel
}

func assertLookup(t *testing.T, idx *Index, scope Scope, namespace, name string, lbls labels.Set, expected ...mcreconcile.Request) {
	t.Helper()

	if expected == nil {
		expected = []mcreconcile.Request{}
	}

	found := idx.Lookup(scope, namespace, name, lbls)
	if !slices.Equal(found, expected) {
		t.Errorf("Lookup(%v, %s/%s, %v):\nexpected %v\ngot      %v", scope, namespace, name, lbls, expected, found)
	}
}

func TestLookupByName(t *testing.T) {
	idx := New()

	queueA := primary("ws-a", "default", "queue-a")
	queueB := primary("ws-a", "default", "queue-b")
	queueOther := primary("ws-b", "default", "queue-a")

	idx.Set(queueA, "widget", []Relation{
		{Scope: kcpScope("ws-a"), Names: names("default", "widget-a")},
		{Scope: serviceScope(), Names: names("synced-default", "widget-a-copy")},
	})
	idx.Set(queueB, "widget", []Relation{
		{Scope: kcpScope("ws-a"), Names: names("default", "widget-b")},
	})
	idx.Set(queueOther, "widget", []Relation{
		{Scope: kcpScope("ws-b"), Names: names("default", "widget-a")},
	})

	// exact matches
	assertLookup(t, idx, kcpScope("ws-a"), "default", "widget-a", nil, queueA)
	assertLookup(t, idx, kcpScope("ws-a"), "default", "widget-b", nil, queueB)
	assertLookup(t, idx, kcpScope("ws-b"), "default", "widget-a", nil, queueOther)
	assertLookup(t, idx, serviceScope(), "synced-default", "widget-a-copy", nil, queueA)

	// wrong namespace, name, side, cluster or resource
	assertLookup(t, idx, kcpScope("ws-a"), "other", "widget-a", nil)
	assertLookup(t, idx, kcpScope("ws-a"), "default", "widget-c", nil)
	assertLookup(t, idx, serviceScope(), "default", "widget-a", nil)
	assertLookup(t, idx, kcpScope("ws-c"), "default", "widget-a", nil)
	assertLookup(t, idx, Scope{Side: SideKcp, Cluster: "ws-a", GroupResource: schema.GroupResource{Resource: "secrets"}}, "default", "widget-a", nil)
}

func TestLookupSharedObject(t *testing.T) {
	idx := New()

	queueA := primary("ws", "default", "queue-a")
	queueB := primary("ws", "default", "queue-b")

	for _, q := range []mcreconcile.Request{queueB, queueA} {
		idx.Set(q, "widget", []Relation{{Scope: kcpScope("ws"), Names: names("default", "shared")}})
	}

	assertLookup(t, idx, kcpScope("ws"), "default", "shared", nil, queueA, queueB)

	// two identifiers of the same primary referring to the same object yield one request
	idx.Set(queueA, "other-widget", []Relation{{Scope: kcpScope("ws"), Names: names("default", "shared")}})
	assertLookup(t, idx, kcpScope("ws"), "default", "shared", nil, queueA, queueB)
}

func TestLookupAnyNamespace(t *testing.T) {
	idx := New()

	queue := primary("ws", "default", "queue")
	idx.Set(queue, "widget", []Relation{{Scope: kcpScope("ws"), Names: names(AnyNamespace, "widget")}})

	assertLookup(t, idx, kcpScope("ws"), "default", "widget", nil, queue)
	assertLookup(t, idx, kcpScope("ws"), "elsewhere", "widget", nil, queue)
	assertLookup(t, idx, kcpScope("ws"), "default", "other", nil)
}

func TestLookupBySelector(t *testing.T) {
	idx := New()

	queueA := primary("ws", "default", "queue-a")
	queueB := primary("ws", "default", "queue-b")

	idx.Set(queueA, "widget", []Relation{{
		Scope:     kcpScope("ws"),
		Selectors: []NamespacedSelector{{Namespace: "default", Selector: mustSelector(t, "owner=queue-a")}},
	}})
	idx.Set(queueB, "widget", []Relation{{
		Scope:     kcpScope("ws"),
		Selectors: []NamespacedSelector{{Namespace: AnyNamespace, Selector: mustSelector(t, "owner=queue-b")}},
	}})

	assertLookup(t, idx, kcpScope("ws"), "default", "any", labels.Set{"owner": "queue-a"}, queueA)
	assertLookup(t, idx, kcpScope("ws"), "other", "any", labels.Set{"owner": "queue-a"})
	assertLookup(t, idx, kcpScope("ws"), "other", "any", labels.Set{"owner": "queue-b"}, queueB)
	assertLookup(t, idx, kcpScope("ws"), "default", "any", labels.Set{"owner": "queue-c"})
	assertLookup(t, idx, kcpScope("ws"), "default", "any", nil)
	assertLookup(t, idx, kcpScope("other-ws"), "default", "any", labels.Set{"owner": "queue-a"})
}

func TestSetReplacesPreviousRelations(t *testing.T) {
	idx := New()

	queue := primary("ws", "default", "queue")

	idx.Set(queue, "widget", []Relation{{
		Scope:     kcpScope("ws"),
		Names:     names("default", "old"),
		Selectors: []NamespacedSelector{{Namespace: "default", Selector: mustSelector(t, "gen=old")}},
	}})
	idx.Set(queue, "widget", []Relation{{
		Scope:     kcpScope("ws"),
		Names:     names("default", "new"),
		Selectors: []NamespacedSelector{{Namespace: "default", Selector: mustSelector(t, "gen=new")}},
	}})

	assertLookup(t, idx, kcpScope("ws"), "default", "old", nil)
	assertLookup(t, idx, kcpScope("ws"), "default", "x", labels.Set{"gen": "old"})
	assertLookup(t, idx, kcpScope("ws"), "default", "new", nil, queue)
	assertLookup(t, idx, kcpScope("ws"), "default", "x", labels.Set{"gen": "new"}, queue)

	// other identifiers of the same primary are left alone
	idx.Set(queue, "secret", []Relation{{Scope: kcpScope("ws"), Names: names("default", "secret")}})
	idx.Set(queue, "widget", nil)

	assertLookup(t, idx, kcpScope("ws"), "default", "new", nil)
	assertLookup(t, idx, kcpScope("ws"), "default", "secret", nil, queue)

	if l := idx.Len(); l != 1 {
		t.Errorf("Expected 1 related resource in index, got %d.", l)
	}
}

func TestForget(t *testing.T) {
	idx := New()

	queueA := primary("ws", "default", "queue-a")
	queueB := primary("ws", "default", "queue-b")

	for _, q := range []mcreconcile.Request{queueA, queueB} {
		idx.Set(q, "widget", []Relation{{
			Scope:     kcpScope("ws"),
			Names:     names("default", "shared"),
			Selectors: []NamespacedSelector{{Namespace: "default", Selector: mustSelector(t, "shared=true")}},
		}})
		idx.Set(q, "secret", []Relation{{Scope: serviceScope(), Names: names("default", q.Name)}})
	}

	idx.Forget(queueA)

	assertLookup(t, idx, kcpScope("ws"), "default", "shared", nil, queueB)
	assertLookup(t, idx, kcpScope("ws"), "default", "x", labels.Set{"shared": "true"}, queueB)
	assertLookup(t, idx, serviceScope(), "default", "queue-a", nil)
	assertLookup(t, idx, serviceScope(), "default", "queue-b", nil, queueB)

	idx.Forget(queueB)
	idx.Forget(queueB) // forgetting twice is fine

	if l := idx.Len(); l != 0 {
		t.Errorf("Expected empty index, got %d related resources.", l)
	}

	if len(idx.names) != 0 || len(idx.selectors) != 0 {
		t.Errorf("Expected all internal maps to be empty, got %d names and %d selector scopes.", len(idx.names), len(idx.selectors))
	}
}

func TestConcurrentAccess(t *testing.T) {
	idx := New()

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			q := primary("ws", "default", fmt.Sprintf("queue-%d", i))
			for j := range 100 {
				idx.Set(q, "widget", []Relation{{Scope: kcpScope("ws"), Names: names("default", fmt.Sprintf("widget-%d", j%5))}})
				idx.Lookup(kcpScope("ws"), "default", "widget-1", nil)
			}
			idx.Forget(q)
		}()
	}
	wg.Wait()

	if l := idx.Len(); l != 0 {
		t.Errorf("Expected empty index, got %d related resources.", l)
	}
}
