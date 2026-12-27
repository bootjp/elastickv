package adapter

import "sync"

// throttleMap stores only *V, so CompareAndDelete compares pointer identity.
// The zero value is ready to use. Do not copy it after first use.
type throttleMap[K comparable, V any] struct{ entries sync.Map }

func (m *throttleMap[K, V]) Load(key K) (*V, bool) {
	value, ok := m.entries.Load(key)
	if !ok {
		return nil, false
	}
	return throttleValue[*V](value), true
}

func (m *throttleMap[K, V]) LoadOrStore(key K, value *V) (*V, bool) {
	actual, loaded := m.entries.LoadOrStore(key, value)
	return throttleValue[*V](actual), loaded
}

func (m *throttleMap[K, V]) Delete(key K) { m.entries.Delete(key) }
func (m *throttleMap[K, V]) CompareAndDelete(key K, value *V) bool {
	return m.entries.CompareAndDelete(key, value)
}
func (m *throttleMap[K, V]) Range(visit func(K, *V) bool) {
	m.entries.Range(func(k, v any) bool { return visit(throttleValue[K](k), throttleValue[*V](v)) })
}

func throttleValue[T any](raw any) T {
	value, ok := raw.(T)
	if !ok {
		panic("invalid throttle map entry")
	}
	return value
}
