// Run from tests/compat_goredis to reuse the pinned official client module.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const wrongType = "WRONGTYPE Operation against a key holding the wrong kind of value"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "client_compat FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("client_compat PASS: pool, concurrent KV, binary data, Pipeline, SET NX PX/DEL, TTL, Hash/List/Set CRUD")
}

func run() error {
	address := os.Getenv("RUDIS_ADDR")
	host, _, err := net.SplitHostPort(address)
	if err != nil || host != "127.0.0.1" {
		return fmt.Errorf("RUDIS_ADDR must be the isolated runner's IPv4 loopback endpoint")
	}
	client := redis.NewClient(&redis.Options{
		Addr: address, Protocol: 2, ClientName: "rudis-client-compat",
		PoolSize: 16, MinIdleConns: 4, MaxRetries: -1,
		DialTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second,
	})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if value, err := client.Ping(ctx).Result(); err != nil || value != "PONG" {
		return fmt.Errorf("pool handshake/PING = %q, %v", value, err)
	}
	if err := concurrentKV(ctx, client); err != nil {
		return err
	}
	if err := binaryData(ctx, client); err != nil {
		return err
	}
	if err := structures(ctx, client); err != nil {
		return err
	}
	if err := pipeline(ctx, client); err != nil {
		return err
	}
	return lockAndTTL(ctx, client)
}

func concurrentKV(ctx context.Context, client *redis.Client) error {
	var workers sync.WaitGroup
	errors := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			for index := 0; index < 32; index++ {
				key := fmt.Sprintf("client:concurrent:%d:%d", worker, index)
				value := fmt.Sprintf("worker=%d\x00\r\nsequence=%d", worker, index)
				if err := client.Set(ctx, key, value, 0).Err(); err != nil {
					errors <- fmt.Errorf("concurrent SET: %w", err)
					return
				}
				if got, err := client.Get(ctx, key).Result(); err != nil || got != value {
					errors <- fmt.Errorf("concurrent GET mismatch, error=%v", err)
					return
				}
			}
		}(worker)
	}
	workers.Wait()
	close(errors)
	for err := range errors {
		return err
	}
	return nil
}

func binaryData(ctx context.Context, client *redis.Client) error {
	for key, value := range map[string]string{"": "", "client:\x00\r\nkey": "\x00\r\n\xffvalue"} {
		if err := client.Set(ctx, key, value, 0).Err(); err != nil {
			return fmt.Errorf("binary SET: %w", err)
		}
		if got, err := client.Get(ctx, key).Result(); err != nil || got != value {
			return fmt.Errorf("binary GET mismatch, error=%v", err)
		}
	}
	return nil
}

func structures(ctx context.Context, client *redis.Client) error {
	if added, err := client.HSet(ctx, "client:hash", "field", "one", "binary\x00\r\n", "two").Result(); err != nil || added != 2 {
		return fmt.Errorf("HSET = %d, %v", added, err)
	}
	if value, err := client.HGet(ctx, "client:hash", "field").Result(); err != nil || value != "one" {
		return fmt.Errorf("HGET = %q, %v", value, err)
	}
	if values, err := client.HGetAll(ctx, "client:hash").Result(); err != nil || len(values) != 2 || values["binary\x00\r\n"] != "two" {
		return fmt.Errorf("HGETALL mismatch, error=%v", err)
	}
	if removed, err := client.HDel(ctx, "client:hash", "field").Result(); err != nil || removed != 1 {
		return fmt.Errorf("HDEL = %d, %v", removed, err)
	}
	if length, err := client.LPush(ctx, "client:list", "a", "b").Result(); err != nil || length != 2 {
		return fmt.Errorf("LPUSH = %d, %v", length, err)
	}
	if length, err := client.RPush(ctx, "client:list", "c").Result(); err != nil || length != 3 {
		return fmt.Errorf("RPUSH = %d, %v", length, err)
	}
	if values, err := client.LRange(ctx, "client:list", 0, -1).Result(); err != nil || strings.Join(values, ",") != "b,a,c" {
		return fmt.Errorf("LRANGE = %v, %v", values, err)
	}
	if value, err := client.LPop(ctx, "client:list").Result(); err != nil || value != "b" {
		return fmt.Errorf("LPOP = %q, %v", value, err)
	}
	if value, err := client.RPop(ctx, "client:list").Result(); err != nil || value != "c" {
		return fmt.Errorf("RPOP = %q, %v", value, err)
	}
	if added, err := client.SAdd(ctx, "client:set", "a", "b", "a").Result(); err != nil || added != 2 {
		return fmt.Errorf("SADD = %d, %v", added, err)
	}
	if member, err := client.SIsMember(ctx, "client:set", "a").Result(); err != nil || !member {
		return fmt.Errorf("SISMEMBER = %t, %v", member, err)
	}
	values, err := client.SMembers(ctx, "client:set").Result()
	if err != nil {
		return fmt.Errorf("SMEMBERS: %w", err)
	}
	sort.Strings(values)
	if strings.Join(values, ",") != "a,b" {
		return fmt.Errorf("SMEMBERS mismatch")
	}
	if removed, err := client.SRem(ctx, "client:set", "a").Result(); err != nil || removed != 1 {
		return fmt.Errorf("SREM = %d, %v", removed, err)
	}
	if _, err := client.Get(ctx, "client:hash").Result(); err == nil || err.Error() != wrongType {
		return fmt.Errorf("WRONGTYPE mismatch: %v", err)
	}
	return nil
}

func pipeline(ctx context.Context, client *redis.Client) error {
	pipe := client.Pipeline()
	set := pipe.Set(ctx, "client:pipeline", "ok", 0)
	get := pipe.Get(ctx, "client:pipeline")
	syntax := pipe.Do(ctx, "SET", "client:invalid", "value", "NX", "XX")
	wrong := pipe.Get(ctx, "client:hash")
	increment := pipe.Incr(ctx, "client:counter")
	ping := pipe.Ping(ctx)
	_, err := pipe.Exec(ctx)
	if err == nil || syntax.Err() == nil || syntax.Err().Error() != "ERR syntax error" {
		return fmt.Errorf("mixed Pipeline must return the syntax error: %v", err)
	}
	if set.Err() != nil || get.Err() != nil || get.Val() != "ok" {
		return fmt.Errorf("valid Pipeline commands failed before error")
	}
	if wrong.Err() == nil || wrong.Err().Error() != wrongType {
		return fmt.Errorf("Pipeline WRONGTYPE mismatch: %v", wrong.Err())
	}
	if increment.Err() != nil || increment.Val() != 1 || ping.Err() != nil || ping.Val() != "PONG" {
		return fmt.Errorf("Pipeline commands after errors did not execute")
	}
	if got, err := client.Get(ctx, "client:counter").Result(); err != nil || got != "1" {
		return fmt.Errorf("post-Pipeline connection/state mismatch: %q, %v", got, err)
	}
	return nil
}

func lockAndTTL(ctx context.Context, client *redis.Client) error {
	const contenders = 16
	var workers sync.WaitGroup
	var winners atomic.Int64
	errors := make(chan error, contenders)
	start := make(chan struct{})
	for contender := 0; contender < contenders; contender++ {
		workers.Add(1)
		go func(contender int) {
			defer workers.Done()
			<-start
			// A non-integral number of seconds makes go-redis use SET NX PX.
			acquired, err := client.SetNX(ctx, "client:lock", strconv.Itoa(contender), 50*time.Second+500*time.Millisecond).Result()
			if err != nil {
				errors <- err
				return
			}
			if acquired {
				winners.Add(1)
			}
		}(contender)
	}
	close(start)
	workers.Wait()
	close(errors)
	for err := range errors {
		return fmt.Errorf("SET NX PX contender: %w", err)
	}
	if winners.Load() != 1 {
		return fmt.Errorf("SET NX PX winners = %d, want 1", winners.Load())
	}
	if ttl, err := client.PTTL(ctx, "client:lock").Result(); err != nil || ttl <= 0 || ttl > 50500*time.Millisecond {
		return fmt.Errorf("lock PTTL = %v, %v", ttl, err)
	}
	if removed, err := client.Del(ctx, "client:lock").Result(); err != nil || removed != 1 {
		return fmt.Errorf("lock DEL = %d, %v", removed, err)
	}
	if err := client.Set(ctx, "client:ttl", "value", 0).Err(); err != nil {
		return err
	}
	if changed, err := client.PExpire(ctx, "client:ttl", 5*time.Second).Result(); err != nil || !changed {
		return fmt.Errorf("PEXPIRE = %t, %v", changed, err)
	}
	if changed, err := client.Persist(ctx, "client:ttl").Result(); err != nil || !changed {
		return fmt.Errorf("PERSIST = %t, %v", changed, err)
	}
	if ttl, err := client.Do(ctx, "PTTL", "client:ttl").Int64(); err != nil || ttl != -1 {
		return fmt.Errorf("persistent PTTL = %v, %v", ttl, err)
	}
	if changed, err := client.PExpire(ctx, "client:ttl", 0).Result(); err != nil || !changed {
		return fmt.Errorf("immediate PEXPIRE = %t, %v", changed, err)
	}
	if exists, err := client.Exists(ctx, "client:ttl").Result(); err != nil || exists != 0 {
		return fmt.Errorf("expired EXISTS = %d, %v", exists, err)
	}
	return nil
}
