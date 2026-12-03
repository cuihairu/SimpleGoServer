package balancer

import (
	"errors"
	"fmt"
	"github.com/cuihairu/simplegoserver/pkg"
	"sync"
)

type WeightedRoundRobinBalancer[T pkg.WeightBackend] struct {
	backends      []T
	currentWeight int
	totalWeight   int
	// weights snapshots each backend's weight at its last Register: all
	// bookkeeping (totalWeight arithmetic, the Next walk) reads these, never
	// the live Weight(). A backend mutated through SetWeight without a
	// re-Register would otherwise desynchronize the sum from the walk —
	// Unregister subtracting a live weight could drive totalWeight to zero
	// or negative and panic Next's modulo.
	weights map[string]int
	rwMutex sync.RWMutex
}

var _ pkg.Balancer[pkg.WeightBackend] = (*WeightedRoundRobinBalancer[pkg.WeightBackend])(nil)

func NewWeightedRoundRobinBalancer[T pkg.WeightBackend]() *WeightedRoundRobinBalancer[T] {
	return &WeightedRoundRobinBalancer[T]{
		backends:      make([]T, 0),
		currentWeight: 0,
		totalWeight:   0,
		weights:       make(map[string]int),
		rwMutex:       sync.RWMutex{},
	}
}

func (b *WeightedRoundRobinBalancer[T]) Next(key string) (T, error) {
	// a write lock, not RLock: Next advances b.currentWeight
	b.rwMutex.Lock()
	defer b.rwMutex.Unlock()
	size := len(b.backends)
	var back T
	if size == 0 {
		return back, errors.New("no backends registered")
	}
	if size == 1 {
		return b.backends[0], nil
	}
	if b.totalWeight <= 0 {
		// Register rejects non-positive weights and every arithmetic step
		// reads the snapshots, so this state is unreachable through the
		// public API — the guard exists so a future edit that breaks the
		// bookkeeping fails here instead of panicking on x % 0.
		return back, fmt.Errorf("weighted round robin: total weight %d is not positive", b.totalWeight)
	}
	b.currentWeight = (b.currentWeight + 1) % b.totalWeight
	current := b.currentWeight
	for i, backend := range b.backends {
		if current < b.weights[backend.Id()] {
			return b.backends[i], nil
		}
		current -= b.weights[backend.Id()]
	}
	return b.backends[0], nil
}

func (b *WeightedRoundRobinBalancer[T]) Register(weightedBackend T) error {
	if weightedBackend.Weight() <= 0 {
		return errors.New("backend has invalid Weight")
	}
	b.rwMutex.Lock()
	defer b.rwMutex.Unlock()
	for _, back := range b.backends {
		if back.Id() != weightedBackend.Id() {
			continue
		}
		// re-registration is the update entry: adjust the sum by the
		// snapshotted delta, never the live weight, and keep the backend's
		// own view in sync
		if snap := b.weights[back.Id()]; snap != weightedBackend.Weight() {
			b.totalWeight += weightedBackend.Weight() - snap
			back.SetWeight(weightedBackend.Weight())
		}
		b.weights[back.Id()] = weightedBackend.Weight()
		return nil
	}
	b.backends = append(b.backends, weightedBackend)
	b.totalWeight += weightedBackend.Weight()
	b.weights[weightedBackend.Id()] = weightedBackend.Weight()
	return nil
}

func (b *WeightedRoundRobinBalancer[T]) Unregister(unregisterBackend T) error {
	b.rwMutex.Lock()
	defer b.rwMutex.Unlock()
	for i, back := range b.backends {
		if back.Id() == unregisterBackend.Id() {
			b.backends = append(b.backends[:i], b.backends[i+1:]...)
			// subtract the snapshotted weight — the live one may have been
			// mutated without a re-Register, and subtracting it would drive
			// totalWeight away from the sum the Next walk uses
			b.totalWeight -= b.weights[back.Id()]
			delete(b.weights, back.Id())
			return nil
		}
	}
	return nil
}

func (b *WeightedRoundRobinBalancer[T]) Size() int {
	b.rwMutex.RLock()
	defer b.rwMutex.RUnlock()
	return len(b.backends)
}

func (b *WeightedRoundRobinBalancer[T]) Iterate(f func(T) bool) {
	b.rwMutex.Lock()
	defer b.rwMutex.Unlock()
	for _, backend := range b.backends {
		if !f(backend) {
			break
		}
	}
}
