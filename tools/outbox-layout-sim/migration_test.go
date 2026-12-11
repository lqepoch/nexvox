package layoutsim

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
)

type layout int

const (
	v1 layout = iota + 1
	v2
)

type phase uint8

const (
	pending phase = iota + 1
	leased
	published
	exhausted
)

type job struct {
	state                    phase
	generation, due, expires int
	identity                 string
}

type row struct {
	job
	revision int
	active   bool
	movedBy  int
}

type slot struct {
	id     string
	layout layout
}

type model struct {
	rows                               map[slot]row
	inventory                          map[string]struct{}
	current                            layout
	epoch, now, operation              int
	stopped, fenced, writersReconciled bool
}

type move struct {
	id                  string
	from, to            layout
	source, destination row
}

var blocked = errors.New("safety precondition not met")
var unknown = errors.New("result unavailable; reconcile")

// Plan is a compare snapshot, not authorization to move.
// 计划仅是用于条件比较的快照，并不授权迁移。
func (m *model) plan(id string, to layout) move {
	return move{id, m.current, to, m.rows[slot{id, m.current}], m.rows[slot{id, to}]}
}

func (m *model) quiesce() {
	m.stopped, m.fenced, m.writersReconciled = true, false, false
}
func (m *model) fence() {
	m.fenced = true
	m.epoch++
}

func (m *model) ready() bool {
	if !m.stopped || !m.fenced || !m.writersReconciled {
		return false
	}
	for _, r := range m.rows {
		if r.active && r.state == leased && r.expires > m.now {
			return false
		}
	}
	return true
}

// transact models a single atomic conditional update to both rows.
// transact 模拟对两条记录执行一次原子条件更新。
func (m *model) transact(p move, loseReply bool) (int, error) {
	k1, k2 := slot{p.id, p.from}, slot{p.id, p.to}
	if _, known := m.inventory[p.id]; !known || !m.ready() || m.current != p.from ||
		p.to != opposite(p.from) || m.rows[k1] != p.source || m.rows[k2] != p.destination ||
		!p.source.active || p.source.identity != p.id || p.destination.active ||
		(p.destination.revision != 0 && (p.destination.identity != p.id || p.destination.movedBy == 0 || p.destination.revision >= p.source.revision)) {
		return 0, blocked
	}
	m.operation++
	rev := p.source.revision + 1
	m.rows[k1] = row{p.source.job, rev, false, m.operation}
	// The destination is one revision newer than its corresponding tombstone.
	// 目标记录的版本比对应的墓碑新一个版本。
	m.rows[k2] = row{p.source.job, rev + 1, true, m.operation}
	if loseReply {
		return 0, unknown
	}
	return m.operation, nil
}

func opposite(l layout) layout {
	if l == v1 {
		return v2
	}
	return v1
}

func (m *model) reconcile(p move) bool {
	a, b := m.rows[slot{p.id, p.from}], m.rows[slot{p.id, p.to}]
	return !a.active && b.active && a.identity == p.id && a.job == p.source.job && b.job == a.job &&
		a.revision == p.source.revision+1 && b.revision == a.revision+1 &&
		a.movedBy > 0 && a.movedBy == b.movedBy
}

func (m *model) one(id string, at layout) bool {
	r := m.rows[slot{id, at}]
	return r.active && r.identity == id && !m.rows[slot{id, opposite(at)}].active
}

func (m *model) reopen(to layout, manifest []string) error {
	if !m.ready() || to != opposite(m.current) || len(manifest) != len(m.inventory) {
		return blocked
	}
	seen := map[string]bool{}
	for _, id := range manifest {
		if _, known := m.inventory[id]; !known || seen[id] || !m.one(id, to) {
			return blocked
		}
		seen[id] = true
	}
	m.current, m.stopped = to, false
	return nil
}

func (m *model) acknowledge(slot slot, epoch, generation int) bool {
	r := m.rows[slot]
	if m.stopped || m.current != slot.layout || m.epoch != epoch || !r.active ||
		r.state != leased || r.generation != generation || r.expires <= m.now {
		return false
	}
	r.state = published
	r.revision++
	m.rows[slot] = r
	return true
}

func TestFiniteSyntheticManifest(t *testing.T) {
	for failureIndex := range 6 {
		for _, ambiguous := range []bool{false, true} {
			name := "refused-before-commit"
			if ambiguous {
				name = "lost-reply-after-commit"
			}
			t.Run(fmt.Sprintf("%s/position-%d", name, failureIndex), func(t *testing.T) {
				m := model{rows: map[slot]row{}, inventory: map[string]struct{}{}, current: v1, epoch: 1, now: 100}
				manifest := []string{"pending", "active", "expired", "published", "exhausted", "reconciled-writer"}
				states := []phase{pending, leased, leased, published, exhausted, pending}
				for i, id := range manifest {
					expiry := m.now
					if id == "active" {
						expiry++
					}
					m.rows[slot{id, v1}] = row{job{states[i], i + 1, m.now + i, expiry, id}, 1, true, 0}
					m.inventory[id] = struct{}{}
				}
				p := m.plan("pending", v2)
				snapshot := maps.Clone(m.rows)
				deny := func(p move) {
					t.Helper()
					if _, err := m.transact(p, false); !errors.Is(err, blocked) {
						t.Fatalf("unsafe move: %v", err)
					}
				}
				deny(p)
				m.quiesce()
				deny(p)
				m.fence()
				deny(p)
				m.writersReconciled = true
				deny(p)
				if !maps.Equal(snapshot, m.rows) {
					t.Fatal("preflight mutated rows")
				}
				m.now++
				for i, id := range manifest {
					p := m.plan(id, v2)
					inject := i == failureIndex
					if inject && !ambiguous {
						stale := p
						stale.source.revision++
						deny(stale)
						if !m.one(id, v1) || m.reconcile(p) {
							t.Fatal("pre-commit failure activated destination")
						}
					}
					op, err := m.transact(p, inject && ambiguous)
					if !m.one(id, v2) || !m.reconcile(p) {
						t.Fatal("no exact reconciliation or dual activation")
					}
					if inject && ambiguous {
						if !errors.Is(err, unknown) || op != 0 {
							t.Fatal("lost reply was reported as known")
						}
						key := slot{id, v2}
						row := m.rows[key]
						corrupt := row
						corrupt.movedBy++
						m.rows[key] = corrupt
						if m.reconcile(p) {
							t.Fatal("reconciled mismatched transaction")
						}
						m.rows[key] = row
					} else if err != nil || op == 0 {
						t.Fatalf("commit: %v", err)
					}
					deny(p)
				}
				if !errors.Is(m.reopen(v2, manifest[:len(manifest)-1]), blocked) {
					t.Fatal("incomplete manifest reopened writers")
				}
				if err := m.reopen(v2, manifest); err != nil {
					t.Fatal(err)
				}
				// A current generation may change after cutover; rollback must not restore the old value.
				// 切换后代次可能变化，回滚不得恢复旧值。
				key := slot{"active", v2}
				r := m.rows[key]
				r.generation++
				r.expires = m.now + 1
				r.revision++
				m.rows[key] = r
				if m.acknowledge(slot{"active", v1}, 1, r.generation-1) || !m.acknowledge(key, m.epoch, r.generation) {
					t.Fatal("old worker was not fenced or new worker was denied")
				}
				only := "v2-only"
				m.rows[slot{only, v2}] = row{job{pending, 1, m.now + 17, 0, only}, 1, true, 0}
				m.inventory[only] = struct{}{}
				m.quiesce()
				m.fence()
				m.writersReconciled = true
				for _, id := range slices.Concat(manifest, []string{only}) {
					p := m.plan(id, v1)
					if _, err := m.transact(p, false); err != nil || !m.reconcile(p) || !m.one(id, v1) {
						t.Fatalf("inverse transaction for %s: %v", id, err)
					}
				}
				if !errors.Is(m.reopen(v1, manifest), blocked) {
					t.Fatal("rollback omitted v2-only job")
				}
				if err := m.reopen(v1, append(manifest, only)); err != nil {
					t.Fatal(err)
				}
				if m.rows[slot{"active", v1}].state != published || m.rows[slot{"active", v1}].generation != r.generation ||
					m.rows[slot{only, v1}].due != m.now+17 {
					t.Fatal("rollback restored a stale state instead of the current checkpoint")
				}
			})
		}
	}
}
