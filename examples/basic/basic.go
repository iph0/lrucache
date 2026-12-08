package main

import (
	"fmt"
	"time"

	"github.com/iph0/lrucache"
)

var evictionReasons = map[int]string{
	lrucache.EvictionReasonDeleted: "deleted",
	lrucache.EvictionReasonCleaned: "cache cleaned",
	lrucache.EvictionReasonExpired: "expired",
}

type evictionStdoutNotifier struct{}

func main() {
	cache := lrucache.New[string, string](
		lrucache.Config{
			TTL:                 time.Millisecond * 300,
			ExpirationPrecision: time.Millisecond * 100,
		},
	)

	cache.SetEvictionNotifier(new(evictionStdoutNotifier))

	cache.Set("foo", "bar")
	fmt.Println("Set: foo")

	cache.Set("moo", "jar")
	fmt.Println("Set: moo")

	cache.Set("zoo", "arr")
	fmt.Println("Set: zoo")

	time.Sleep(time.Second)

	cache.Cleanup()
}

func (n *evictionStdoutNotifier) Notify(en *lrucache.Entry[string, string]) {
	fmt.Printf("Evicted: %s, %s, %s\n", en.Key, en.Value,
		evictionReasons[en.EvictionReason])
}
