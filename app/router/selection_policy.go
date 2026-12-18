package router

import (
	"slices"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/session"
)

// AllowedTags returns a snapshot of the balancer's outbounds, including
// those with no current observations.
func (r *Router) AllowedTags(balancer string) []string {
	b := (*r.balancers.Load())[balancer]
	if b == nil {
		return nil
	}
	tags, err := b.SelectOutbounds()
	if err != nil {
		return nil
	}
	return slices.Clone(tags)
}

// RankedTags reports all qualified least-load candidates in rank order,
// before Expected and Baselines limit the pool for random selection.
func (r *Router) RankedTags(balancer string) []string {
	b := (*r.balancers.Load())[balancer]
	if b == nil {
		return nil
	}
	strategy, ok := b.strategy.(*LeastLoadStrategy)
	if !ok {
		return nil
	}
	tags, err := b.SelectOutbounds()
	if err != nil {
		return nil
	}
	return nodeTags(strategy.getNodes(tags))
}

type selectionPolicy struct {
	pick     func(string) string
	pickFlow func(string, *session.FlowObserver) (string, session.FlowReservation)
}

// SetSelectionPolicy lets a policy replace the native choice with another
// outbound selected by this balancer. Manual overrides always take priority.
// Calls to pick may overlap. Passing nil detaches the policy.
func (r *Router) SetSelectionPolicy(balancer string, pick func(string) string) error {
	if pick == nil {
		return r.setPolicy(balancer, nil)
	}
	return r.setPolicy(balancer, &selectionPolicy{pick: pick})
}

// SetFlowSelectionPolicy lets a synchronized policy reserve an observed
// stream in the same critical section as the route decision. The callback
// must return flows.Reserve() exactly once. For unobserved routes flows is
// nil and Reserve returns a zero reservation. Overridden or rejected choices
// are dispatched without observation. Passing nil detaches the policy.
func (r *Router) SetFlowSelectionPolicy(balancer string, pick func(string, *session.FlowObserver) (string, session.FlowReservation)) error {
	if pick == nil {
		return r.setPolicy(balancer, nil)
	}
	return r.setPolicy(balancer, &selectionPolicy{pickFlow: pick})
}

func (r *Router) setPolicy(balancer string, policy *selectionPolicy) error {
	b := (*r.balancers.Load())[balancer]
	if b == nil {
		return errors.New("unknown balancer ", balancer)
	}
	b.policy.Store(policy)
	return nil
}

func (b *Balancer) validateSelection(policy *selectionPolicy, native, tag string) (string, bool) {
	if override := b.override.Get(); override != "" {
		return override, false
	}
	if tag == "" || tag == native {
		return native, tag != "" && policy == b.policy.Load()
	}
	// The selector may have changed while the policy was running.
	candidates, err := b.SelectOutbounds()
	if policy.pickFlow != nil {
		// An override can also arrive during the selector lookup.
		if override := b.override.Get(); override != "" {
			return override, false
		}
	}
	if err == nil && policy == b.policy.Load() && slices.Contains(candidates, tag) {
		return tag, true
	}
	return native, false
}

// FlowWatermark snapshots the last allocated stream ID, including streams
// with no callbacks yet. The flow sink is configured before Start.
func (r *Router) FlowWatermark() uint64 {
	if r == nil {
		return 0
	}
	return r.flows.LastID()
}
