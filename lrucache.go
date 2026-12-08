package lrucache

import (
	"container/list"
	"sync"
	"time"
)

const (
	// EvictionReasonDeleted eviction reason. It means, that entry was evicted by calling
	// Delete method.
	EvictionReasonDeleted = 1

	// EvictionReasonCleaned eviction reason. It means, that entry was evicted by
	// calling Clean method.
	EvictionReasonCleaned = 2

	// EvictionReasonExpired eviction reason. It means, that entry was evicted by
	// expiration timeout.
	EvictionReasonExpired = 3
)

// Cache is thread-safe LRU cache with TTL.
type Cache[K comparable, V any] struct {
	config           Config
	storage          map[K]*list.Element
	evictionQueue    *list.List
	evictionNotifier EvictionNotifier[K, V]
	ticker           *time.Ticker
	stop             chan struct{}
	wg               sync.WaitGroup
	mx               *sync.RWMutex
}

// Config is a structure with configuration parameters for LRU cache.
type Config struct {
	MaxEntries          int
	TTL                 time.Duration
	ExpirationPrecision time.Duration
}

// Entry represents a cache entry.
type Entry[K comparable, V any] struct {
	Key            K
	Value          V
	Expires        time.Time
	EvictionReason int
}

// EvictionNotifier is the interface for eviction notifiers.
type EvictionNotifier[K comparable, V any] interface {
	Notify(*Entry[K, V])
}

// New method creates a new Cache. If MaxEntries is zero, the cache has no limit
// and it's entries evicted only by TTL. If TTL is zero, the keys will be evicted
// only when maximum size will be reached. If MaxEntries is zero and TTL is zero
// then assumed that eviction is done by the caller.
func New[K comparable, V any](config Config) *Cache[K, V] {
	if config.TTL > 0 &&
		config.ExpirationPrecision <= 0 {

		config.ExpirationPrecision = time.Second
	}

	return &Cache[K, V]{
		config: config,
		mx:     &sync.RWMutex{},
	}
}

func (c *Cache[K, V]) SetEvictionNotifier(notifr EvictionNotifier[K, V]) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.evictionNotifier = notifr
}

// Set method adds a value to the cache.
func (c *Cache[K, V]) Set(key K, value V) {
	en := c.set(key, value)

	if en != nil {
		c.notifyEviction(en)
	}
}

// Replace method replaces the key if it already exists. The expiration remains the same.
func (c *Cache[K, V]) Replace(key K, value V) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		c.init()
	}

	if el, ok := c.storage[key]; ok {
		en := el.Value.(*Entry[K, V])
		en.Value = value
	}
}

// Get method retrieves a value of the key.
func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		var zero V
		return zero, false
	}

	if el, ok := c.storage[key]; ok {
		en := el.Value.(*Entry[K, V])

		if c.config.TTL > 0 {
			en.Expires = time.Now().Add(c.config.TTL)
		}

		c.evictionQueue.MoveToBack(el)

		return en.Value, true
	}

	var zero V

	return zero, false
}

func (c *Cache[K, V]) Peek(key K) (V, bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		var zero V
		return zero, false
	}

	if el, ok := c.storage[key]; ok {
		en := el.Value.(*Entry[K, V])
		return en.Value, true
	}

	var zero V

	return zero, false
}

// Touch method updates usage state of the key.
func (c *Cache[K, V]) Touch(key K) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		return
	}

	if el, ok := c.storage[key]; ok {
		en := el.Value.(*Entry[K, V])

		if c.config.TTL > 0 {
			en.Expires = time.Now().Add(c.config.TTL)
		}

		c.evictionQueue.MoveToBack(el)
	}
}

// Exists method checks the key existence. The expiration remains the same.
func (c *Cache[K, V]) Exists(key K) bool {
	c.mx.RLock()
	defer c.mx.RUnlock()

	if c.storage == nil {
		return false
	}

	if _, ok := c.storage[key]; ok {
		return true
	}

	return false
}

// Range method calls f sequentially for each key and value present in the cache.
// If f returns false, range stops the iteration. Range method does not change
// TTL of keys.
func (c *Cache[K, V]) Range(f func(K, V) bool) {
	c.mx.RLock()
	defer c.mx.RUnlock()

	for key, el := range c.storage {
		en := el.Value.(*Entry[K, V])
		value := en.Value

		if ok := f(key, value); !ok {
			return
		}
	}
}

// Delete method removes the key from the cache.
func (c *Cache[K, V]) Delete(key K) {
	en := c.delete(key)

	if en != nil {
		c.notifyEviction(en)
	}
}

// DeleteOldest method removes the oldest key from the cache.
func (c *Cache[K, V]) DeleteOldest() {
	en := c.deleteOldest()

	if en != nil {
		c.notifyEviction(en)
	}
}

// Len method returns the cache length.
func (c *Cache[K, V]) Len() int {
	c.mx.RLock()
	defer c.mx.RUnlock()

	if c.storage == nil {
		return 0
	}

	return c.evictionQueue.Len()
}

// Cleanup method removes all keys from the cache.
func (c *Cache[K, V]) Cleanup() {
	c.mx.Lock()

	if c.storage == nil {
		c.mx.Unlock()
		return
	}

	close(c.stop)

	storage := c.storage
	c.storage = nil
	c.evictionQueue = nil

	if c.ticker != nil {
		c.ticker.Stop()
	}

	c.mx.Unlock()

	c.wg.Wait()

	for _, el := range storage {
		en := el.Value.(*Entry[K, V])
		en.EvictionReason = EvictionReasonCleaned
		c.notifyEviction(en)
	}
}

func (c *Cache[K, V]) init() {
	c.storage = make(map[K]*list.Element)
	c.evictionQueue = list.New()
	c.stop = make(chan struct{})

	if c.config.TTL > 0 {
		c.ticker = time.NewTicker(c.config.ExpirationPrecision)
		c.watch()
	}
}

func (c *Cache[K, V]) set(key K, value V) *Entry[K, V] {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		c.init()
	}

	if el, ok := c.storage[key]; ok {
		en := el.Value.(*Entry[K, V])
		en.Value = value

		if c.config.TTL > 0 {
			en.Expires = time.Now().Add(c.config.TTL)
		}

		c.evictionQueue.MoveToBack(el)

		return nil
	}

	en := &Entry[K, V]{
		Key:   key,
		Value: value,
	}

	if c.config.TTL > 0 {
		en.Expires = time.Now().Add(c.config.TTL)
	}

	el := c.evictionQueue.PushBack(en)
	c.storage[key] = el

	if c.config.MaxEntries > 0 &&
		c.evictionQueue.Len() > c.config.MaxEntries {
		return c.delOldest()
	}

	return nil
}

func (c *Cache[K, V]) delete(key K) *Entry[K, V] {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		return nil
	}

	if el, ok := c.storage[key]; ok {
		return c.del(el, EvictionReasonDeleted)
	}

	return nil
}

func (c *Cache[K, V]) deleteOldest() *Entry[K, V] {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		return nil
	}

	return c.delOldest()
}

func (c *Cache[K, V]) watch() {
	c.wg.Add(1)

	go func() {
		defer c.wg.Done()

		for {
			select {
			case <-c.stop:
				return
			case <-c.ticker.C:
				c.deleteExpired()
			}
		}
	}()
}

func (c *Cache[K, V]) deleteExpired() {
	ens := c.delExpired()

	for _, en := range ens {
		c.notifyEviction(en)
	}
}

func (c *Cache[K, V]) delExpired() []*Entry[K, V] {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.storage == nil {
		return nil
	}

	var ens []*Entry[K, V]

	for c.evictionQueue.Len() > 0 {
		el := c.evictionQueue.Front()
		en := el.Value.(*Entry[K, V])

		if time.Now().Before(en.Expires) {
			break
		}

		ens = append(ens, c.del(el, EvictionReasonExpired))
	}

	return ens
}

func (c *Cache[K, V]) delOldest() *Entry[K, V] {
	el := c.evictionQueue.Front()

	if el != nil {
		return c.del(el, EvictionReasonDeleted)
	}

	return nil
}

func (c *Cache[K, V]) del(el *list.Element, reason int) *Entry[K, V] {
	en := el.Value.(*Entry[K, V])
	delete(c.storage, en.Key)
	c.evictionQueue.Remove(el)
	en.EvictionReason = reason

	return en
}

func (c *Cache[K, V]) notifyEviction(en *Entry[K, V]) {
	c.mx.RLock()
	notifr := c.evictionNotifier
	c.mx.RUnlock()

	if notifr != nil {
		notifr.Notify(en)
	}
}
