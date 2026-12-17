package router

import (
	"slices"

	"github.com/xtls/xray-core/common/errors"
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

// SetSelectionPolicy lets a policy replace the native choice with another
// outbound selected by this balancer. Manual overrides always take priority.
// Calls to pick may overlap. Passing nil detaches the policy.
func (r *Router) SetSelectionPolicy(balancer string, pick func(string) string) error {
	b := (*r.balancers.Load())[balancer]
	if b == nil {
		return errors.New("unknown balancer ", balancer)
	}
	if pick == nil {
		b.policy.Store(nil)
	} else {
		b.policy.Store(&pick)
	}
	return nil
}

func (b *Balancer) applyPolicy(native string) string {
	policy := b.policy.Load()
	if policy == nil {
		return native
	}
	tag := (*policy)(native)
	if override := b.override.Get(); override != "" {
		return override
	}
	if tag == "" || tag == native {
		return native
	}
	// The selector may have changed while the policy was running.
	candidates, err := b.SelectOutbounds()
	if err == nil && policy == b.policy.Load() && slices.Contains(candidates, tag) {
		return tag
	}
	return native
}

// FlowWatermark snapshots the last allocated stream ID, including streams
// with no callbacks yet. The flow sink is configured before Start.
func (r *Router) FlowWatermark() uint64 {
	if r == nil {
		return 0
	}
	return r.flows.LastID()
}
