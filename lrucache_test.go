package lrucache_test

import (
	"sort"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iph0/lrucache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
)

type evictionChanNotifier chan *lrucache.Entry[string, string]

type CacheTestSuite struct {
	suite.Suite
	config   lrucache.Config
	cache    *lrucache.Cache[string, string]
	evNotifr evictionChanNotifier
}

func TestBasic(t *testing.T) {
	tests := []struct {
		name   string
		config lrucache.Config
	}{
		{
			name: "cache without TTL",
			config: lrucache.Config{
				MaxEntries: 2,
			},
		},
		{
			name: "cache with TTL",
			config: lrucache.Config{
				TTL:                 time.Hour,
				ExpirationPrecision: time.Second,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name,
			func(t *testing.T) {
				suite.Run(t,
					&CacheTestSuite{
						config: test.config,
					},
				)
			},
		)
	}
}

func TestTouchTTLExtension(t *testing.T) {
	synctest.Test(t,
		func(t *testing.T) {
			cache := lrucache.New[string, string](
				lrucache.Config{
					TTL:                 time.Second,
					ExpirationPrecision: 10 * time.Millisecond,
				},
			)

			defer cache.Cleanup()

			cache.Set("key", "value")

			time.Sleep(600 * time.Millisecond)
			cache.Touch("key")

			time.Sleep(600 * time.Millisecond)
			synctest.Wait()

			assert.True(t, cache.Exists("key"))

			time.Sleep(500 * time.Millisecond)
			synctest.Wait()

			assert.False(t, cache.Exists("key"))
		},
	)
}

func TestMaxEntries(t *testing.T) {
	evNotifr := make(evictionChanNotifier, 1)

	cache := lrucache.New[string, string](
		lrucache.Config{
			MaxEntries: 2,
		},
	)

	cache.SetEvictionNotifier(evNotifr)

	cache.Set("foo", "foo:val")
	cache.Set("bar", "bar:val")
	cache.Set("moo", "moo:val")

	assert.False(t, cache.Exists("foo"))

	en := <-evNotifr

	assert.Equal(t, "foo", en.Key)
	assert.Equal(t, "foo:val", en.Value)
	assert.Equal(t, lrucache.EvictionReasonDeleted, en.EvictionReason)

	assert.Equal(t, 2, cache.Len())
}

func TestWithTTL(t *testing.T) {
	synctest.Test(t,
		func(t *testing.T) {
			evNotifr := make(evictionChanNotifier, 3)

			cache := lrucache.New[string, string](
				lrucache.Config{
					TTL:                 100 * time.Microsecond,
					ExpirationPrecision: 10 * time.Microsecond,
				},
			)

			cache.SetEvictionNotifier(evNotifr)

			defer func() {
				cache.Cleanup()
				close(evNotifr)
			}()

			cache.Set("foo", "foo:val")

			time.Sleep(99 * time.Microsecond)
			synctest.Wait()

			assert.True(t, cache.Exists("foo"))

			time.Sleep(time.Microsecond)
			synctest.Wait()

			assert.False(t, cache.Exists("foo"))

			var en *lrucache.Entry[string, string]

			select {
			case en = <-evNotifr:
			default:
				t.Fatal("Did not evict the entry after TTL exceeded")
			}

			assert.Equal(t, "foo", en.Key)
			assert.Equal(t, "foo:val", en.Value)
			assert.Equal(t, lrucache.EvictionReasonExpired, en.EvictionReason)

			assert.Equal(t, 0, cache.Len())
		},
	)
}

func (s *CacheTestSuite) SetupTest() {
	s.cache = lrucache.New[string, string](s.config)
	s.evNotifr = make(evictionChanNotifier, 1)

	s.cache.SetEvictionNotifier(s.evNotifr)
}

func (s *CacheTestSuite) TearDownTest() {
	s.cache.SetEvictionNotifier(nil)
	s.cache.Cleanup()
}

func (s *CacheTestSuite) TestSetGet() {
	s.cache.Set("foo", "foo:valA")
	value, ok := s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:valA", value)

	s.cache.Set("foo", "foo:valB")
	value, ok = s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:valB", value)

	value, ok = s.cache.Get("bar")

	s.False(ok)
	s.Zero(value)

}

func (s *CacheTestSuite) TestReplace() {
	s.cache.Set("foo", "foo:valA")
	value, ok := s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:valA", value)

	s.cache.Replace("foo", "foo:valB")
	value, ok = s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:valB", value)

	s.cache.Replace("bar", "bar:valB")
	value, ok = s.cache.Get("bar")

	s.False(ok)
	s.Zero(value)
}

func (s *CacheTestSuite) TestPeek() {
	s.cache.Set("foo", "foo:val")
	value, ok := s.cache.Peek("foo")

	s.True(ok)
	s.Equal("foo:val", value)

	value, ok = s.cache.Peek("bar")

	s.False(ok)
	s.Zero(value)
}

func (s *CacheTestSuite) TestExists() {
	s.cache.Set("foo", "foo:val")
	ok := s.cache.Exists("foo")

	s.True(ok)

	ok = s.cache.Exists("bar")

	s.False(ok)
}

func (s *CacheTestSuite) TestLen() {
	s.cache.Set("foo", "foo:val")
	s.cache.Set("bar", "bar:val")

	s.Equal(2, s.cache.Len())
}

func (s *CacheTestSuite) TestTouch() {
	s.cache.Set("foo", "foo:val")
	s.cache.Touch("foo")

	s.Equal(1, s.cache.Len())

	s.cache.Touch("bar")

	s.False(s.cache.Exists("bar"))
	s.Equal(1, s.cache.Len())
}

func (s *CacheTestSuite) TestRange() {
	s.cache.Set("foo", "foo:val")
	s.cache.Set("bar", "bar:val")

	var keys []string
	var values []string

	s.cache.Range(
		func(key, value string) bool {
			keys = append(keys, key)
			values = append(values, value)

			return true
		},
	)

	sort.Strings(keys)
	sort.Strings(values)

	s.ElementsMatch([]string{"bar", "foo"}, keys)
	s.ElementsMatch([]string{"bar:val", "foo:val"}, values)

}

func (s *CacheTestSuite) TestDelete() {
	s.cache.Set("foo", "foo:val")
	value, ok := s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:val", value)

	s.cache.Delete("foo")
	value, ok = s.cache.Get("foo")

	s.False(ok)
	s.Zero(value)

	en := <-s.evNotifr

	s.Equal("foo", en.Key)
	s.Equal("foo:val", en.Value)
	s.Equal(lrucache.EvictionReasonDeleted, en.EvictionReason)
}

func (s *CacheTestSuite) TestDeleteOldest() {
	s.cache.Set("foo", "foo:val")
	s.cache.Set("bar", "bar:val")

	value, ok := s.cache.Get("foo")

	s.True(ok)
	s.Equal("foo:val", value)

	value, ok = s.cache.Get("bar")

	s.True(ok)
	s.Equal("bar:val", value)

	s.cache.DeleteOldest()
	value, ok = s.cache.Get("foo")

	s.False(ok)
	s.Zero(value)

	en := <-s.evNotifr

	s.Equal("foo", en.Key)
	s.Equal("foo:val", en.Value)
	s.Equal(lrucache.EvictionReasonDeleted, en.EvictionReason)
}

func (s *CacheTestSuite) TestCleanup() {
	s.cache.Set("foo", "foo:val")
	s.cache.Set("bar", "bar:val")

	s.Equal(2, s.cache.Len())

	var keys []string
	var values []string
	var evReason []int

	var wg sync.WaitGroup

	wg.Go(
		func() {
			for en := range s.evNotifr {
				keys = append(keys, en.Key)
				values = append(values, en.Value)
				evReason = append(evReason, en.EvictionReason)
			}
		},
	)

	s.cache.Cleanup()
	close(s.evNotifr)

	wg.Wait()

	s.Equal(0, s.cache.Len())

	sort.Strings(keys)
	sort.Strings(values)
	sort.Ints(evReason)

	s.ElementsMatch([]string{"bar", "foo"}, keys)
	s.ElementsMatch([]string{"bar:val", "foo:val"}, values)
	s.ElementsMatch([]int{lrucache.EvictionReasonCleaned,
		lrucache.EvictionReasonCleaned}, evReason)
}

func (c evictionChanNotifier) Notify(entry *lrucache.Entry[string, string]) {
	c <- entry
}
