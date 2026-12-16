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
	"github.com/kcp-dev/api-syncagent/internal/projection"
	"github.com/kcp-dev/api-syncagent/internal/sync/relindex"
	syncagentv1alpha1 "github.com/kcp-dev/api-syncagent/sdk/apis/syncagent/v1alpha1"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"
)

// relationTrace collects every object name and label selector that a related resource refers to
// while it is being resolved, on both the origin and the destination side. Names are recorded
// regardless of whether the objects exist. All methods are safe to call on a nil trace, in which
// case they do nothing.
type relationTrace struct {
	anyNamespace    bool
	originNames     []types.NamespacedName
	originSelectors []relindex.NamespacedSelector
	destNames       []types.NamespacedName
}

// matchAnyNamespace makes all subsequently recorded origin names and selectors match in every
// namespace. Destination names are always recorded verbatim, as they refer to copies the agent
// manages itself.
func (t *relationTrace) matchAnyNamespace() {
	if t != nil {
		t.anyNamespace = true
	}
}

func (t *relationTrace) originNamespace(namespace string) string {
	if t.anyNamespace {
		return relindex.AnyNamespace
	}

	return namespace
}

func (t *relationTrace) addOrigin(namespace, name string) {
	if t != nil {
		t.originNames = append(t.originNames, types.NamespacedName{Namespace: t.originNamespace(namespace), Name: name})
	}
}

func (t *relationTrace) addOriginSelector(namespace string, selector labels.Selector) {
	if t != nil {
		t.originSelectors = append(t.originSelectors, relindex.NamespacedSelector{Namespace: t.originNamespace(namespace), Selector: selector})
	}
}

func (t *relationTrace) addDestination(namespace, name string) {
	if t != nil {
		t.destNames = append(t.destNames, types.NamespacedName{Namespace: namespace, Name: name})
	}
}

// newRelationTrace returns a trace if the related resource's relations should be indexed, nil
// otherwise.
func (s *ResourceSyncer) newRelationTrace(relRes syncagentv1alpha1.RelatedResourceSpec) *relationTrace {
	if s.relationIndex == nil || relRes.Watch == nil || relRes.Watch.ByRelationship == nil {
		return nil
	}

	return &relationTrace{}
}

// indexRelations stores the traced relations of a related resource in the relation index, so that
// the byRelationship watch handlers can map changes on related objects back to the primary object.
func (s *ResourceSyncer) indexRelations(remote syncSide, relRes syncagentv1alpha1.RelatedResourceSpec, trace *relationTrace) {
	if trace == nil {
		return
	}

	originScope, destScope := relationScopes(relRes, string(remote.clusterName))

	s.relationIndex.Set(PrimaryRequest(remote.clusterName, remote.object.GetNamespace(), remote.object.GetName()), relRes.Identifier, []relindex.Relation{
		{
			Scope:     originScope,
			Names:     trace.originNames,
			Selectors: trace.originSelectors,
		},
		{
			Scope: destScope,
			Names: trace.destNames,
		},
	})
}

// relationScopes returns the index scopes for the origin and destination side of a related
// resource, for a primary object in the given kcp logical cluster.
func relationScopes(relRes syncagentv1alpha1.RelatedResourceSpec, clusterName string) (origin, dest relindex.Scope) {
	origin = relindex.Scope{GroupResource: projection.RelatedResourceGVR(&relRes).GroupResource()}
	dest = relindex.Scope{GroupResource: projection.RelatedResourceProjectedGVR(&relRes).GroupResource()}

	if relRes.Origin == syncagentv1alpha1.RelatedResourceOriginService {
		origin.Side = relindex.SideService
		dest.Side = relindex.SideKcp
		dest.Cluster = clusterName
	} else {
		origin.Side = relindex.SideKcp
		origin.Cluster = clusterName
		dest.Side = relindex.SideService
	}

	return origin, dest
}

// PrimaryRequest returns the reconcile request for a primary object in kcp.
func PrimaryRequest[T ~string](clusterName T, namespace, name string) mcreconcile.Request {
	return mcreconcile.Request{
		ClusterName: multicluster.ClusterName(clusterName),
		Request: reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: namespace, Name: name},
		},
	}
}
