package blocklist

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/internal/safego"
)

// Entry is one admin-set ban.
type Entry struct {
	// Domain is the registrable domain (or operator label) to ban, lower-cased.
	Domain string `json:"domain"`
	// RPCTypes limits the ban to these RPC types. Empty means every type.
	RPCTypes []string `json:"rpc_types,omitempty"`
	// Reason is free text for the next operator.
	Reason string `json:"reason,omitempty"`
	// Since is when the ban was set.
	Since time.Time `json:"since"`
}

// ErrPropagation reports that a change applied to this replica but did not
// reach the shared backend, so peers do not have it. The local change stands.
var ErrPropagation = errors.New("blocked domain did not propagate to redis")

// ErrNotFound is returned by Release for a domain no admin entry covers.
var ErrNotFound = errors.New("no admin-set entry for that domain")

// Backend persists admin entries. Save and Delete are the writes an admin
// request makes; Load is what every replica polls to learn what the others
// wrote.
type Backend interface {
	Save(ctx context.Context, e Entry) error
	Delete(ctx context.Context, domain string) error
	Load(ctx context.Context) ([]Entry, error)
}

// Applier is where the union goes: the protocol's SetBlockedDomains.
type Applier interface {
	SetBlockedDomains(entries []config.BlockedDomain) error
}

// Manager owns the union of the config base and the admin entries.
type Manager struct {
	apply   Applier
	backend Backend
	// pollInterval is how often Load runs to pick up peers' writes. Zero
	// means never — the memory backend has no peers.
	pollInterval time.Duration

	// writeMu is held across a whole Set, Release or poll, backend calls
	// included, so the three never interleave. A poll that was sending an
	// owed ban again while an admin released it used to write the ban back
	// after the release had landed, and every replica took it up again.
	//
	// An admin write waits for the lock before it applies even here, so it
	// waits out the backend calls ahead of it. Each runs on bound's deadline,
	// which the Redis client does not keep during a socket read: while Redis
	// accepts and does not answer, a poll or an admin write holds the lock
	// until the first read timeout that ends after the deadline, 5 s at the
	// client's default. The polls then run back to back, and a waiting admin
	// write can lose the lock to one more of them before its turn.
	writeMu sync.Mutex
	// unsent is the writes this replica applied and the backend did not
	// take, by domain; writeMu guards it. Each poll sends them again and lays
	// them back over what it loaded. Without it the poll replaced the entries
	// with the backend's copy, so a ban set while Redis was away was gone
	// from the one replica that had it a few seconds later, and a release
	// came back.
	unsent map[string]unsentWrite

	mu      sync.Mutex
	base    []config.BlockedDomain
	entries map[string]Entry
}

// unsentWrite is one write still owed to the backend.
type unsentWrite struct {
	entry   Entry
	release bool
}

// settle records how the backend write for domain ended: owed again when it
// failed, nothing owed when it landed. The caller holds writeMu.
func (m *Manager) settle(domain string, w unsentWrite, err error) error {
	if err != nil {
		m.unsent[domain] = w
		return fmt.Errorf("%w: %v", ErrPropagation, err)
	}
	delete(m.unsent, domain)
	return nil
}

// resend tries the owed writes once more and forgets the ones that landed.
// The caller holds writeMu, so it stops at the first failure: the backend is
// most likely still away, and one timeout is enough to hold the lock for.
func (m *Manager) resend(ctx context.Context) {
	for domain, w := range m.unsent {
		var err error
		if w.release {
			err = m.backend.Delete(ctx, domain)
		} else {
			err = m.backend.Save(ctx, w.entry)
		}
		if err != nil {
			return
		}
		delete(m.unsent, domain)
	}
}

// bound puts a deadline of half a poll interval on a backend call made under
// writeMu. Without one a Redis that accepts and never answers held the lock
// for the client's own retries (four reads of 5 s by default). The memory
// backend has no interval and cannot hang.
//
// shortcut: the Redis client looks at the deadline between attempts, not
// during a socket read, so a call ends at the first read timeout to pass
// after the deadline and not at the deadline: measured 5 s at the client's
// defaults and 2 s with read_timeout 2s, each on a 100 ms deadline against
// a listener that never answers. Give the blocklist a client with
// ContextTimeoutEnabled when a ban has to apply sooner than that during a
// Redis hang.
func (m *Manager) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if m.pollInterval <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, m.pollInterval/2)
}

// Option configures a Manager.
type Option func(*Manager)

// WithPollInterval sets how often the backend is re-read for peers' changes.
func WithPollInterval(d time.Duration) Option {
	return func(m *Manager) { m.pollInterval = d }
}

// New returns a Manager over apply and backend, with base as the config
// entries. Nothing is applied until SetBlockedDomains or Start.
func New(apply Applier, backend Backend, base []config.BlockedDomain, opts ...Option) *Manager {
	m := &Manager{
		apply:   apply,
		backend: backend,
		base:    append([]config.BlockedDomain(nil), base...),
		entries: make(map[string]Entry),
		unsent:  make(map[string]unsentWrite),
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Start loads the backend once, applies the union, and — when a poll
// interval is set — keeps re-reading it so a peer's ban lands here too. A
// first load that fails is returned, and the poll starts anyway: a pod that
// booted while Redis was away used to apply the config list alone until its
// next restart.
func (m *Manager) Start(ctx context.Context) error {
	err := m.reload(ctx)
	if m.pollInterval <= 0 {
		return err
	}
	safego.GoCtx(ctx, nil, "blocklist.poll", func(ctx context.Context) {
		ticker := time.NewTicker(m.pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				safego.Run(nil, "blocklist.reload", func() { _ = m.reload(ctx) })
			}
		}
	})
	return err
}

// SetBlockedDomains replaces the config base and re-applies the union. It is
// the seam a config reload writes through, so Manager satisfies the same
// interface the protocol did before it sat in between.
func (m *Manager) SetBlockedDomains(base []config.BlockedDomain) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.base
	m.base = append([]config.BlockedDomain(nil), base...)
	if err := m.applyLocked(); err != nil {
		m.base = prev
		return err
	}
	return nil
}

// Set adds or replaces an admin entry, applies it here, then persists it.
// A union the protocol rejects (an unknown rpc_type, say) is not stored and
// the error is the protocol's. A backend failure after a successful apply is
// ErrPropagation, wrapped.
func (m *Manager) Set(ctx context.Context, e Entry) error {
	e.Domain = strings.ToLower(strings.TrimSpace(e.Domain))
	if e.Domain == "" {
		return errors.New("domain is required")
	}
	for i, t := range e.RPCTypes {
		e.RPCTypes[i] = strings.ToLower(strings.TrimSpace(t))
	}
	if e.Since.IsZero() {
		e.Since = time.Now().UTC()
	}

	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	m.mu.Lock()
	prev, had := m.entries[e.Domain]
	m.entries[e.Domain] = e
	if err := m.applyLocked(); err != nil {
		if had {
			m.entries[e.Domain] = prev
		} else {
			delete(m.entries, e.Domain)
		}
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()

	ctx, cancel := m.bound(ctx)
	defer cancel()
	return m.settle(e.Domain, unsentWrite{entry: e}, m.backend.Save(ctx, e))
}

// Release removes an admin entry. A domain only the config lists is
// ErrNotFound: the file owns it.
func (m *Manager) Release(ctx context.Context, domain string) error {
	domain = strings.ToLower(strings.TrimSpace(domain))

	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	m.mu.Lock()
	prev, had := m.entries[domain]
	if !had {
		m.mu.Unlock()
		return ErrNotFound
	}
	delete(m.entries, domain)
	if err := m.applyLocked(); err != nil {
		m.entries[domain] = prev
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()

	ctx, cancel := m.bound(ctx)
	defer cancel()
	return m.settle(domain, unsentWrite{release: true}, m.backend.Delete(ctx, domain))
}

// Entries returns the admin-set entries, sorted by domain.
func (m *Manager) Entries() []Entry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.entriesLocked()
}

// Base returns the config entries currently in force.
func (m *Manager) Base() []config.BlockedDomain {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]config.BlockedDomain(nil), m.base...)
}

// Shared reports whether admin entries reach other replicas: only a backend
// polled for peers' writes has any.
func (m *Manager) Shared() bool { return m.pollInterval > 0 }

// Len returns the number of admin-set entries.
func (m *Manager) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

// reload replaces the admin entries with the backend's and re-applies when
// they differ. A backend read failure keeps what is here. A write the backend
// has not taken yet is sent again first, and stands over what was loaded
// until it lands.
func (m *Manager) reload(ctx context.Context) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	ctx, cancel := m.bound(ctx)
	defer cancel()
	m.resend(ctx)
	loaded, err := m.backend.Load(ctx)
	if err != nil {
		return err
	}
	next := make(map[string]Entry, len(loaded))
	for _, e := range loaded {
		e.Domain = strings.ToLower(strings.TrimSpace(e.Domain))
		if e.Domain != "" {
			next[e.Domain] = e
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for domain, w := range m.unsent {
		if w.release {
			delete(next, domain)
		} else {
			next[domain] = w.entry
		}
	}
	if sameEntries(m.entries, next) {
		return nil
	}
	prev := m.entries
	m.entries = next
	if err := m.applyLocked(); err != nil {
		m.entries = prev
		return err
	}
	return nil
}

// applyLocked hands the union to the protocol. Config first, admin entries
// after: the protocol's compiler treats a later "all types" entry as widening
// an earlier typed one and never narrows, so order only decides that.
func (m *Manager) applyLocked() error {
	union := make([]config.BlockedDomain, 0, len(m.base)+len(m.entries))
	union = append(union, m.base...)
	for _, e := range m.entriesLocked() {
		union = append(union, config.BlockedDomain{Domain: e.Domain, RPCTypes: e.RPCTypes})
	}
	return m.apply.SetBlockedDomains(union)
}

func (m *Manager) entriesLocked() []Entry {
	return slices.SortedFunc(maps.Values(m.entries), func(a, b Entry) int { return strings.Compare(a.Domain, b.Domain) })
}

func sameEntries(a, b map[string]Entry) bool {
	return maps.EqualFunc(a, b, func(ea, eb Entry) bool {
		return ea.Reason == eb.Reason && ea.Since.Equal(eb.Since) && slices.Equal(ea.RPCTypes, eb.RPCTypes)
	})
}
