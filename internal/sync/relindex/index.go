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

// Package relindex implements an in-memory reverse index from related objects to the primary
// objects they belong to. The sync controller fills the index while it resolves the related
// resources of a primary object, and the "byRelationship" watch handlers use it to map a changed
// related object back to exactly those primary objects that refer to it.
//
// The index is purely an optimization for event routing: it is rebuilt on every reconciliation of
// a primary object, starts empty when a controller starts (every primary object is reconciled
// once at startup anyway) and stale entries can only cause additional, never missing,
// reconciliations of the primary objects they point to.
package relindex

import (
	"slices"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"
)

// Side identifies the cluster side on which a related object lives.
type Side string

const (
	// SideKcp denotes objects inside kcp workspaces.
	SideKcp Side = "kcp"
	// SideService denotes objects on the service cluster.
	SideService Side = "service"
)

// AnyNamespace can be used as the namespace of a Name or Selector to match related objects in
// all namespaces. This is used when the namespace of a related object is itself determined by a
// label selector, so that objects in namespaces that only begin to match later are still found.
const AnyNamespace = "*"

// Scope identifies a set of related objects of one resource on one side of one cluster.
// For SideService, Cluster is always empty; for SideKcp it is the logical cluster name.
type Scope struct {
	Side          Side
	GroupResource schema.GroupResource
	Cluster       string
}

// NamespacedSelector is a label selector, scoped to a namespace (or AnyNamespace).
type NamespacedSelector struct {
	Namespace string
	Selector  labels.Selector
}

// Relation describes all related objects in one Scope that belong to a primary object.
type Relation struct {
	Scope     Scope
	Names     []types.NamespacedName
	Selectors []NamespacedSelector
}

// owner identifies one related resource (by its identifier) of one primary object.
type owner struct {
	primary    mcreconcile.Request
	identifier string
}

type nameKey struct {
	scope     Scope
	namespace string
	name      string
}

type selectorEntry struct {
	owner    owner
	selector NamespacedSelector
}

// Index is a concurrency-safe reverse index from related objects to primary objects.
// The zero value is not usable, use New instead.
type Index struct {
	lock sync.RWMutex

	// relations remembers what was indexed for each owner, so it can be removed again.
	relations map[owner][]Relation

	// names maps a concrete (or AnyNamespace) object name to its owners.
	names map[nameKey]map[owner]struct{}

	// selectors holds all label selectors, grouped by scope.
	selectors map[Scope][]selectorEntry
}

// New returns a new, empty index.
func New() *Index {
	return &Index{
		relations: map[owner][]Relation{},
		names:     map[nameKey]map[owner]struct{}{},
		selectors: map[Scope][]selectorEntry{},
	}
}

// Set replaces all relations of the given related resource identifier of the primary object.
// Setting no relations removes the related resource from the index.
func (i *Index) Set(primary mcreconcile.Request, identifier string, relations []Relation) {
	o := owner{primary: primary, identifier: identifier}

	i.lock.Lock()
	defer i.lock.Unlock()

	i.removeLocked(o)

	if len(relations) == 0 {
		return
	}

	for _, rel := range relations {
		for _, name := range rel.Names {
			key := nameKey{scope: rel.Scope, namespace: name.Namespace, name: name.Name}

			owners, ok := i.names[key]
			if !ok {
				owners = map[owner]struct{}{}
				i.names[key] = owners
			}

			owners[o] = struct{}{}
		}

		for _, sel := range rel.Selectors {
			i.selectors[rel.Scope] = append(i.selectors[rel.Scope], selectorEntry{owner: o, selector: sel})
		}
	}

	i.relations[o] = relations
}

// Forget removes all relations of the given primary object from the index.
func (i *Index) Forget(primary mcreconcile.Request) {
	i.lock.Lock()
	defer i.lock.Unlock()

	for o := range i.relations {
		if o.primary == primary {
			i.removeLocked(o)
		}
	}
}

func (i *Index) removeLocked(o owner) {
	relations, ok := i.relations[o]
	if !ok {
		return
	}

	for _, rel := range relations {
		for _, name := range rel.Names {
			key := nameKey{scope: rel.Scope, namespace: name.Namespace, name: name.Name}

			if owners, ok := i.names[key]; ok {
				delete(owners, o)

				if len(owners) == 0 {
					delete(i.names, key)
				}
			}
		}

		if len(rel.Selectors) > 0 {
			entries := slices.DeleteFunc(i.selectors[rel.Scope], func(e selectorEntry) bool {
				return e.owner == o
			})

			if len(entries) == 0 {
				delete(i.selectors, rel.Scope)
			} else {
				i.selectors[rel.Scope] = entries
			}
		}
	}

	delete(i.relations, o)
}

// Lookup returns all primary objects that the given related object belongs to, based on its scope,
// namespace, name and labels. The result is sorted and free of duplicates.
func (i *Index) Lookup(scope Scope, namespace, name string, objLabels labels.Set) []mcreconcile.Request {
	i.lock.RLock()
	defer i.lock.RUnlock()

	found := map[mcreconcile.Request]struct{}{}

	for _, ns := range []string{namespace, AnyNamespace} {
		for o := range i.names[nameKey{scope: scope, namespace: ns, name: name}] {
			found[o.primary] = struct{}{}
		}
	}

	for _, entry := range i.selectors[scope] {
		if _, ok := found[entry.owner.primary]; ok {
			continue
		}

		if entry.selector.Namespace != AnyNamespace && entry.selector.Namespace != namespace {
			continue
		}

		if entry.selector.Selector.Matches(objLabels) {
			found[entry.owner.primary] = struct{}{}
		}
	}

	result := make([]mcreconcile.Request, 0, len(found))
	for req := range found {
		result = append(result, req)
	}

	slices.SortFunc(result, func(a, b mcreconcile.Request) int {
		return strings.Compare(a.String(), b.String())
	})

	return result
}

// Len returns the number of related resources (primary object + identifier) in the index.
func (i *Index) Len() int {
	i.lock.RLock()
	defer i.lock.RUnlock()

	return len(i.relations)
}
