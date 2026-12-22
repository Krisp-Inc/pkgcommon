package pkgcommon

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/go-redis/redis/v7"
	"github.com/patrickmn/go-cache"
)

// redis
type RedisCache struct {
	client *redis.Client
}

// in memory
type InMemoryCache struct {
	client *cache.Cache
	mu     sync.Mutex // serializes CompareAndSet against Set and Delete
}

type AppCache interface {
	Set(key string, value interface{}, exp time.Duration) error
	Get(key string) (string, error)
	Exists(key string) int64
	Delete(Key string) (int64, error)
	// CompareAndSet atomically sets key to value (with expiry exp) only if its current value
	// equals expected, or expected == "" and the key is absent (an empty stored value is not absent). exp must be > 0.
	CompareAndSet(key, expected, value string, exp time.Duration) (bool, error)
}

var errCASNeedsTTL = errors.New("CompareAndSet requires a positive expiry")

// compareAndSetScript runs the compare and the write as one atomic step in Redis.
var compareAndSetScript = redis.NewScript(`local cur = redis.call('GET', KEYS[1]); if (cur == false and ARGV[1] == '') or (ARGV[1] ~= '' and cur == ARGV[1]) then redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]); return 1 end; return 0`)

// global cache var
var MyCache AppCache

// redis cache
func InitRedisCache() {
	dbIndex, _ := strconv.Atoi(os.Getenv("REDIS_DB"))
	host := fmt.Sprintf("%s:%s", os.Getenv("REDIS_HOST"), os.Getenv("REDIS_PORT"))
	password := os.Getenv("REDIS_PASSWORD")

	//return redisCache
	MyCache = &RedisCache{
		client: redis.NewClient(&redis.Options{
			Addr:     host,
			Password: password,
			DB:       dbIndex,
		}),
	}
}

// in momory cache
func InitInMemoryCache() {
	MyCache = &InMemoryCache{
		client: cache.New(5*time.Minute, 10*time.Minute),
	}
}

// Set create a new item in redis with expiry
func (cache *RedisCache) Set(key string, value interface{}, exp time.Duration) error {
	_, err := cache.client.Ping().Result()
	if err != nil {
		return err
	}

	// serialize Post object to JSON
	_, err = cache.client.Set(key, value, exp).Result()
	if err != nil {
		return err
	}

	return nil
}

// CompareAndSet writes value only if key still holds expected ("" = key absent)
func (cache *RedisCache) CompareAndSet(key, expected, value string, exp time.Duration) (bool, error) {
	if exp <= 0 {
		return false, errCASNeedsTTL
	}

	// PX takes whole milliseconds, so round sub-millisecond TTLs up to 1ms
	ms := exp.Milliseconds()
	if ms < 1 {
		ms = 1
	}

	res, err := compareAndSetScript.Run(cache.client, []string{key}, expected, value, ms).Int64()
	if err != nil {
		return false, err
	}

	return res == 1, nil
}

// Get a item by key from redis
func (cache *RedisCache) Get(key string) (string, error) {

	duration, err := cache.client.TTL(key).Result()
	if err != nil {
		return "", err
	}

	switch {
	case cache.client.Keys(key) == nil:
		return "", errors.New("invalid code")
	case duration.Seconds() == -2:
		return "", errors.New("key does not exist")
	case duration.Seconds() == -1:
		return "", errors.New("the key will not expire")
	}

	val, err := cache.client.Get(key).Result()

	if err != nil {
		return "", err
	}

	return val, nil

}

// Delete item from by from redis
func (cache *RedisCache) Delete(key string) (int64, error) {

	d, err := cache.client.Del(key).Result()
	if err != nil {
		return 0, err
	}
	return d, err
}

// Exists check item is exist in redis
func (cache *RedisCache) Exists(key string) int64 {

	val, err := cache.client.Exists(key).Result()
	if err != nil {
		panic(err)
	}

	return val
}

// in memory
func (cache *InMemoryCache) Set(key string, value interface{}, exp time.Duration) error {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	cache.client.Set(key, value, exp)
	return nil
}

func (cache *InMemoryCache) Get(key string) (string, error) {

	val, found := cache.client.Get(key)
	if !found {
		return "", fmt.Errorf("%v Not Found", key)
	}

	return val.(string), nil
}

// CompareAndSet writes value only if key still holds expected ("" = key absent)
func (cache *InMemoryCache) CompareAndSet(key, expected, value string, exp time.Duration) (bool, error) {
	if exp <= 0 {
		return false, errCASNeedsTTL
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()

	cur, found := cache.client.Get(key)
	if found {
		// "" means absent, and a non-string stored value never matches
		if s, ok := cur.(string); !ok || expected == "" || s != expected {
			return false, nil
		}
	} else if expected != "" {
		return false, nil
	}

	cache.client.Set(key, value, exp)
	return true, nil
}

// delete always return 1
func (cache *InMemoryCache) Delete(key string) (int64, error) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	cache.client.Delete(key)
	return 1, nil
}

// Exists check item is exist in redis
func (cache *InMemoryCache) Exists(key string) int64 {

	_, expTime, found := cache.client.GetWithExpiration(key)
	isExpired := math.Signbit(float64(time.Until(expTime)))
	if found && isExpired {
		return 1
	}

	return 0
}
