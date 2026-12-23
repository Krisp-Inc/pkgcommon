// pkgcommon's init() exits the process when the working directory has no .env
// file; run these with one present (an empty file is enough).
// The Redis cases run only when PKGCOMMON_TEST_REDIS_ADDR (host:port) is set.
package pkgcommon

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-redis/redis/v7"
	"github.com/patrickmn/go-cache"
)

func newTestInMemoryCache() *InMemoryCache {
	return &InMemoryCache{client: cache.New(time.Minute, time.Minute)}
}

func newTestRedisCache(t *testing.T) *RedisCache {
	t.Helper()
	addr := os.Getenv("PKGCOMMON_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("PKGCOMMON_TEST_REDIS_ADDR not set")
	}
	db := 7
	if v := os.Getenv("PKGCOMMON_TEST_REDIS_DB"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("bad PKGCOMMON_TEST_REDIS_DB: %v", err)
		}
		db = n
	}
	c := &RedisCache{client: redis.NewClient(&redis.Options{Addr: addr, DB: db})}
	t.Cleanup(func() { c.client.Close() })
	return c
}

func randomKey(t *testing.T, c AppCache) string {
	t.Helper()
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	key := "pkgcommon_cas_test_" + hex.EncodeToString(b)
	t.Cleanup(func() { c.Delete(key) })
	return key
}

func casMustBe(t *testing.T, c AppCache, key, expected, value string, want bool) {
	t.Helper()
	got, err := c.CompareAndSet(key, expected, value, time.Minute)
	if err != nil {
		t.Fatalf("CompareAndSet(%q, %q, %q): unexpected error: %v", key, expected, value, err)
	}
	if got != want {
		t.Fatalf("CompareAndSet(%q, %q, %q) = %v, want %v", key, expected, value, got, want)
	}
}

func valueMustBe(t *testing.T, c AppCache, key, want string) {
	t.Helper()
	got, err := c.Get(key)
	if err != nil || got != want {
		t.Fatalf("Get(%q) = %q, %v; want %q", key, got, err, want)
	}
}

func valueMustBeAbsent(t *testing.T, c AppCache, key string) {
	t.Helper()
	if got, err := c.Get(key); err == nil {
		t.Fatalf("Get(%q) = %q, want an error (key absent)", key, got)
	}
}

// runCompareAndSetCases is shared by the in-memory and Redis implementations.
func runCompareAndSetCases(t *testing.T, c AppCache) {
	t.Run("absent key with empty expected sets", func(t *testing.T) {
		key := randomKey(t, c)
		casMustBe(t, c, key, "", "v1", true)
		valueMustBe(t, c, key, "v1")
	})

	t.Run("absent key with non-empty expected is untouched", func(t *testing.T) {
		key := randomKey(t, c)
		casMustBe(t, c, key, "old", "v1", false)
		valueMustBeAbsent(t, c, key)
	})

	t.Run("matching value sets", func(t *testing.T) {
		key := randomKey(t, c)
		casMustBe(t, c, key, "", "v1", true)
		casMustBe(t, c, key, "v1", "v2", true)
		valueMustBe(t, c, key, "v2")
	})

	t.Run("mismatching value leaves it unchanged", func(t *testing.T) {
		key := randomKey(t, c)
		casMustBe(t, c, key, "", "v1", true)
		casMustBe(t, c, key, "other", "v2", false)
		valueMustBe(t, c, key, "v1")
	})

	t.Run("empty expected on an existing key fails", func(t *testing.T) {
		key := randomKey(t, c)
		casMustBe(t, c, key, "", "v1", true)
		casMustBe(t, c, key, "", "v2", false)
		valueMustBe(t, c, key, "v1")
	})

	t.Run("empty expected does not match an empty stored value", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.Set(key, "", time.Minute); err != nil {
			t.Fatal(err)
		}
		casMustBe(t, c, key, "", "v", false)
		valueMustBe(t, c, key, "")
	})

	t.Run("revocation marker is never overwritten", func(t *testing.T) {
		key := randomKey(t, c)
		const marker = `{"revoked":true}`
		casMustBe(t, c, key, "", "old", true)
		if err := c.Set(key, marker, time.Minute); err != nil {
			t.Fatal(err)
		}
		casMustBe(t, c, key, "old", "new", false)
		valueMustBe(t, c, key, marker)
	})

	t.Run("non-positive expiry is an error", func(t *testing.T) {
		key := randomKey(t, c)
		for _, exp := range []time.Duration{0, -time.Second} {
			if ok, err := c.CompareAndSet(key, "", "v1", exp); err == nil || ok {
				t.Fatalf("exp=%v: got (%v, %v), want error", exp, ok, err)
			}
		}
		valueMustBeAbsent(t, c, key)
	})

	t.Run("only one concurrent caller wins", func(t *testing.T) {
		const rounds, n = 200, 20
		for r := 0; r < rounds; r++ {
			key := randomKey(t, c)
			casMustBe(t, c, key, "", "start", true)

			start := make(chan struct{})
			var wins atomic.Int32
			winner := make([]bool, n)
			var wg sync.WaitGroup
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					ok, err := c.CompareAndSet(key, "start", fmt.Sprintf("v%d", i), time.Minute)
					if err != nil {
						t.Errorf("round %d goroutine %d: %v", r, i, err)
						return
					}
					if ok {
						winner[i] = true
						wins.Add(1)
					}
				}(i)
			}
			close(start)
			wg.Wait()

			if got := wins.Load(); got != 1 {
				t.Fatalf("round %d: winners = %d, want 1", r, got)
			}
			for i, w := range winner {
				if w {
					valueMustBe(t, c, key, fmt.Sprintf("v%d", i))
				}
			}
		}
	})
}

func TestInMemoryCacheCompareAndSet(t *testing.T) {
	runCompareAndSetCases(t, newTestInMemoryCache())
}

func TestInMemoryCacheCompareAndSetNonStringValue(t *testing.T) {
	c := newTestInMemoryCache()
	c.Set("k", 42, time.Minute)
	casMustBe(t, c, "k", "42", "v", false)
}

func TestRedisCacheCompareAndSet(t *testing.T) {
	c := newTestRedisCache(t)
	runCompareAndSetCases(t, c)

	t.Run("ttl is applied", func(t *testing.T) {
		key := randomKey(t, c)
		mustHaveFullTTL := func(when string) {
			t.Helper()
			ttl, err := c.client.PTTL(key).Result()
			if err != nil || ttl <= 59*time.Second || ttl > time.Minute {
				t.Fatalf("PTTL after %s = %v, %v; want 59s < ttl <= 60s", when, ttl, err)
			}
		}
		casMustBe(t, c, key, "", "v1", true)
		mustHaveFullTTL("create")
		casMustBe(t, c, key, "v1", "v2", true)
		mustHaveFullTTL("update")
	})

	t.Run("wrong type is an error and leaves the key alone", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.client.LPush(key, "x").Err(); err != nil {
			t.Fatal(err)
		}
		if ok, err := c.CompareAndSet(key, "", "v", time.Minute); err == nil || ok {
			t.Fatalf("got (%v, %v), want error", ok, err)
		}
		if got, err := c.client.LRange(key, 0, -1).Result(); err != nil || len(got) != 1 || got[0] != "x" {
			t.Fatalf("LRANGE = %v, %v; want [x]", got, err)
		}
	})
}

type cmdRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *cmdRecorder) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	r.mu.Lock()
	r.names = append(r.names, cmd.Name())
	r.mu.Unlock()
	return ctx, nil
}

func (r *cmdRecorder) AfterProcess(ctx context.Context, cmd redis.Cmder) error { return nil }

func (r *cmdRecorder) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (r *cmdRecorder) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	return nil
}

func TestRedisCacheGet(t *testing.T) {
	c := newTestRedisCache(t)

	// Get returns redis.Nil for an absent key.
	mustBeMissing := func(t *testing.T, key string) {
		t.Helper()
		if got, err := c.Get(key); err != redis.Nil {
			t.Fatalf("Get(%q) = %q, %v; want redis.Nil", key, got, err)
		}
	}

	t.Run("key with ttl returns its value", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.Set(key, "v", time.Minute); err != nil {
			t.Fatal(err)
		}
		valueMustBe(t, c, key, "v")
	})

	t.Run("missing key", func(t *testing.T) {
		mustBeMissing(t, randomKey(t, c))
	})

	t.Run("key without expiry is returned", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.client.Set(key, "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
		valueMustBe(t, c, key, "v")
	})

	t.Run("glob characters are looked up literally", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.Set(key, "v", time.Minute); err != nil {
			t.Fatal(err)
		}
		mustBeMissing(t, key+"*")
	})

	t.Run("sends only GET", func(t *testing.T) {
		key := randomKey(t, c)
		if err := c.Set(key, "v", time.Minute); err != nil {
			t.Fatal(err)
		}
		rec := &cmdRecorder{}
		c.client.AddHook(rec)
		valueMustBe(t, c, key, "v")

		rec.mu.Lock()
		defer rec.mu.Unlock()
		if len(rec.names) != 1 || rec.names[0] != "get" {
			t.Fatalf("commands sent by Get = %v; want exactly [get]", rec.names)
		}
	})
}
