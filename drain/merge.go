package drain

import (
	"cmp"
	"context"
	"slices"

	"github.com/pokt-network/sage/domain"
)

// Merge is local's drains plus peer's, for an instance that honours another
// instance's drains — today canary-sage following mainnet's auto drains
// (docs/auto-drain.md §10). An endpoint either drains is drained. Set and
// Release act on local only: a peer's drain is released where it was set.
func Merge(local, peer Store) Store { return merged{Store: local, peer: peer} }

type merged struct {
	Store
	peer Store
}

// Drained reports a drain in either store.
func (m merged) Drained(serviceID domain.ServiceID, operator string, rpcType domain.RPCType) bool {
	return m.Store.Drained(serviceID, operator, rpcType) || m.peer.Drained(serviceID, operator, rpcType)
}

// Active lists both stores' live drains, sorted by Operator then RPCType. An
// operator drained in both is listed once, with the later end: it is one
// drain to everything that reads this, and the drain gauge's labels are the
// key, so two rows for it failed the whole /metrics scrape.
func (m merged) Active(ctx context.Context, serviceID domain.ServiceID) []Entry {
	out := append(m.Store.Active(ctx, serviceID), m.peer.Active(ctx, serviceID)...)
	if len(out) == 0 {
		return nil
	}
	slices.SortFunc(out, func(a, b Entry) int { return cmp.Or(cmpEntry(a, b), b.Until.Compare(a.Until)) })
	return slices.CompactFunc(out, func(a, b Entry) bool { return a.Key == b.Key })
}
