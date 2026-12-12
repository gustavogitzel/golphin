package schemastore

import (
	"context"
	"sync"

	"github.com/gustavogitzel/golphin/serialization"
)

// Cache memoizes schema definitions by SchemaKey, shared between register and
// get. It is safe for concurrent use.
type Cache struct {
	mu sync.RWMutex
	m  map[serialization.SchemaKey]serialization.SchemaDefinition
}

// NewCache builds an empty Cache.
func NewCache() *Cache {
	return &Cache{m: make(map[serialization.SchemaKey]serialization.SchemaDefinition)}
}

// RegisterMiddleware returns a RegisterMiddleware that skips registration when
// the key is already cached and stores the definition after a successful
// registration.
func (c *Cache) RegisterMiddleware() RegisterMiddleware {
	return func(next RegisterFunc) RegisterFunc {
		return func(ctx context.Context, key serialization.SchemaKey, definition serialization.SchemaDefinition, mode serialization.SchemaCompatibilityMode) error {
			if c.has(key) {
				return nil
			}
			if err := next(ctx, key, definition, mode); err != nil {
				return err
			}
			c.set(key, definition)
			return nil
		}
	}
}

// GetMiddleware returns a GetMiddleware that serves cached definitions and
// stores the result of a successful retrieval.
func (c *Cache) GetMiddleware() GetMiddleware {
	return func(next GetFunc) GetFunc {
		return func(ctx context.Context, key serialization.SchemaKey) (serialization.SchemaDefinition, error) {
			if definition, ok := c.get(key); ok {
				return definition, nil
			}
			definition, err := next(ctx, key)
			if err != nil {
				return "", err
			}
			c.set(key, definition)
			return definition, nil
		}
	}
}

func (c *Cache) has(key serialization.SchemaKey) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.m[key]
	return ok
}

func (c *Cache) get(key serialization.SchemaKey) (serialization.SchemaDefinition, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	d, ok := c.m[key]
	return d, ok
}

func (c *Cache) set(key serialization.SchemaKey, definition serialization.SchemaDefinition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[key] = definition
}
