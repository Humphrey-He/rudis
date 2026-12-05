package compat

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	serverProcess *exec.Cmd
	client        *redis.Client
	serverAddress string
)

func TestMain(m *testing.M) {
	binary := os.Getenv("RUDIS_BIN")
	if binary == "" {
		fmt.Fprintln(os.Stderr, "RUDIS_BIN must point to a built rudis executable")
		os.Exit(2)
	}

	var err error
	serverAddress, serverProcess, err = startRudis(binary)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start rudis:", err)
		os.Exit(1)
	}

	client = redis.NewClient(&redis.Options{
		Addr:         serverAddress,
		Protocol:     2,
		ClientName:   "rudis-goredis-compat",
		PoolSize:     32,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRetries:   0,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := waitForRedis(ctx, client); err != nil {
		cancel()
		stopRudis()
		fmt.Fprintln(os.Stderr, "wait for rudis:", err)
		os.Exit(1)
	}
	cancel()

	code := m.Run()
	_ = client.Close()
	stopRudis()
	os.Exit(code)
}

func TestRESP2HandshakeAndAtomicSetNX(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING failed during RESP2 handshake: %v", err)
	}
	if err := client.Do(ctx, "SELECT", "0").Err(); err != nil {
		t.Fatalf("SELECT 0 failed: %v", err)
	}
	if err := client.Do(ctx, "SELECT", "1").Err(); err == nil {
		t.Fatal("SELECT 1 unexpectedly succeeded")
	}
	helloErr := client.Do(ctx, "HELLO", "3").Err()
	if helloErr == nil || !strings.Contains(strings.ToLower(helloErr.Error()), "unknown command") {
		t.Fatalf("HELLO 3 error = %v, want explicit unknown-command error", helloErr)
	}

	lockKey := testKey("lock")
	first, err := client.SetNX(ctx, lockKey, "token-a", 5*time.Minute).Result()
	if err != nil || !first {
		t.Fatalf("first SET NX EX result = (%t, %v), want (true, nil)", first, err)
	}
	second, err := client.SetNX(ctx, lockKey, "token-b", 5*time.Minute).Result()
	if err != nil || second {
		t.Fatalf("second SET NX EX result = (%t, %v), want (false, nil)", second, err)
	}
	rawSetKey := testKey("raw-set")
	rawSet, err := client.Do(ctx, "SET", rawSetKey, "locked", "EX", "300", "NX").Text()
	if err != nil || rawSet != "OK" {
		t.Fatalf("SET key value EX 300 NX = (%q, %v), want (OK, nil)", rawSet, err)
	}
	if err := client.Do(ctx, "SET", rawSetKey, "replacement", "EX", "300", "NX").Err(); err != redis.Nil {
		t.Fatalf("second SET NX error = %v, want redis.Nil for a null bulk response", err)
	}

	ttl, err := client.PTTL(ctx, lockKey).Result()
	if err != nil || ttl <= 0 || ttl > 5*time.Minute {
		t.Fatalf("PTTL = (%s, %v), want a positive TTL no greater than five minutes", ttl, err)
	}
	value, err := client.Get(ctx, lockKey).Result()
	if err != nil || value != "token-a" {
		t.Fatalf("GET = (%q, %v), want token-a", value, err)
	}

	secondKey := testKey("delete")
	if err := client.Set(ctx, secondKey, "value", 0).Err(); err != nil {
		t.Fatal("SET second DEL key:", err)
	}
	deleted, err := client.Del(ctx, lockKey, secondKey).Result()
	if err != nil || deleted != 2 {
		t.Fatalf("multi-key DEL = (%d, %v), want (2, nil)", deleted, err)
	}
}

func TestXAddApproxTrimAndRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream := testKey("trim")

	var previousID string
	for index := 0; index < 250; index++ {
		id, err := client.XAdd(ctx, &redis.XAddArgs{
			Stream: stream,
			MaxLen: 50,
			Approx: true,
			Values: map[string]interface{}{
				"sequence": strconv.Itoa(index),
				"kind":     "worker.status",
			},
		}).Result()
		if err != nil {
			t.Fatalf("XADD %d failed: %v", index, err)
		}
		if previousID != "" && !streamIDLess(previousID, id) {
			t.Fatalf("XADD IDs are not strictly increasing: %q then %q", previousID, id)
		}
		previousID = id
	}

	length, err := client.XLen(ctx, stream).Result()
	if err != nil || length > 150 || length == 0 {
		t.Fatalf("XLEN = (%d, %v), want a nonempty approximately trimmed stream no longer than 150", length, err)
	}

	entries, err := client.XRangeN(ctx, stream, "-", "+", 1).Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("XRANGE = (%d entries, %v), want one entry", len(entries), err)
	}
	if _, ok := entries[0].Values["sequence"]; !ok {
		t.Fatalf("XRANGE entry is missing sequence field: %#v", entries[0].Values)
	}
}

func TestZSetCommandsAndSingleKeyCAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	zset := testKey("zset")
	added, err := client.ZAdd(ctx, zset,
		redis.Z{Score: 2, Member: "job-b"},
		redis.Z{Score: 1, Member: "job-c"},
		redis.Z{Score: 1, Member: "job-a"},
	).Result()
	if err != nil || added != 3 {
		t.Fatalf("ZADD = (%d, %v), want (3, nil)", added, err)
	}

	rank, err := client.ZRank(ctx, zset, "job-a").Result()
	if err != nil || rank != 0 {
		t.Fatalf("ZRANK job-a = (%d, %v), want (0, nil)", rank, err)
	}
	score, err := client.ZScore(ctx, zset, "job-c").Result()
	if err != nil || score != 1 {
		t.Fatalf("ZSCORE job-c = (%g, %v), want (1, nil)", score, err)
	}

	entries, err := client.ZRangeWithScores(ctx, zset, 0, -1).Result()
	if err != nil || len(entries) != 3 {
		t.Fatalf("ZRANGE WITHSCORES = (%#v, %v), want three entries", entries, err)
	}
	if entries[0].Member != "job-a" || entries[1].Member != "job-c" || entries[2].Member != "job-b" {
		t.Fatalf("ZRANGE order = %#v, want score then member-byte order", entries)
	}

	byScore, err := client.ZRangeByScoreWithScores(ctx, zset, &redis.ZRangeBy{
		Min:    "-inf",
		Max:    "+inf",
		Offset: 1,
		Count:  1,
	}).Result()
	if err != nil || len(byScore) != 1 || byScore[0].Member != "job-c" {
		t.Fatalf("ZRANGEBYSCORE LIMIT = (%#v, %v), want job-c", byScore, err)
	}

	changed, err := client.Do(ctx, "ZADD", zset, "NX", "3", "job-b").Int64()
	if err != nil || changed != 0 {
		t.Fatalf("ZADD NX existing member = (%d, %v), want (0, nil)", changed, err)
	}
	changed, err = client.Do(ctx, "ZADD", zset, "XX", "GT", "CH", "4", "job-b").Int64()
	if err != nil || changed != 1 {
		t.Fatalf("ZADD XX GT higher score = (%d, %v), want (1, nil)", changed, err)
	}
	removed, err := client.ZRemRangeByScore(ctx, zset, "-inf", "1").Result()
	if err != nil || removed != 2 {
		t.Fatalf("ZREMRANGEBYSCORE = (%d, %v), want (2, nil)", removed, err)
	}
	cardinality, err := client.ZCard(ctx, zset).Result()
	if err != nil || cardinality != 1 {
		t.Fatalf("ZCARD = (%d, %v), want (1, nil)", cardinality, err)
	}

	wrongType := testKey("zset-wrongtype")
	if err := client.Set(ctx, wrongType, "string", 0).Err(); err != nil {
		t.Fatal("SET wrong-type key:", err)
	}
	if _, err := client.ZCard(ctx, wrongType).Result(); err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("ZCARD wrong type error = %v, want WRONGTYPE", err)
	}

	lock := testKey("cas-lock")
	if err := client.Set(ctx, lock, "owner-a", time.Minute).Err(); err != nil {
		t.Fatal("SET lock:", err)
	}
	updated, err := client.Do(ctx, "SETIFEQ", lock, "owner-b", "owner-a", "PX", 30_000).Int64()
	if err != nil || updated != 1 {
		t.Fatalf("SETIFEQ = (%d, %v), want (1, nil)", updated, err)
	}
	updated, err = client.Do(ctx, "SETIFEQ", lock, "owner-c", "owner-a").Int64()
	if err != nil || updated != 0 {
		t.Fatalf("SETIFEQ mismatch = (%d, %v), want (0, nil)", updated, err)
	}
	value, err := client.Get(ctx, lock).Result()
	if err != nil || value != "owner-b" {
		t.Fatalf("GET after SETIFEQ = (%q, %v), want owner-b", value, err)
	}

	deleted, err := client.Do(ctx, "DELIFEQ", lock, "owner-a").Int64()
	if err != nil || deleted != 0 {
		t.Fatalf("DELIFEQ mismatch = (%d, %v), want (0, nil)", deleted, err)
	}
	deleted, err = client.Do(ctx, "DELIFEQ", lock, "owner-b").Int64()
	if err != nil || deleted != 1 {
		t.Fatalf("DELIFEQ match = (%d, %v), want (1, nil)", deleted, err)
	}
}

func TestConcurrentBlockingReadersWakeAndTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	stream := testKey("blocking")
	const readers = 4
	results := make(chan *redis.XStream, readers)
	errors := make(chan error, readers)

	for range readers {
		go func() {
			response, err := client.XRead(ctx, &redis.XReadArgs{
				Streams: []string{stream, "$"},
				Count:   1,
				Block:   3 * time.Second,
			}).Result()
			if err != nil {
				errors <- err
				return
			}
			if len(response) == 0 {
				errors <- fmt.Errorf("XREAD returned an empty stream list after wakeup")
				return
			}
			results <- &response[0]
		}()
	}

	// Give every goroutine time to register its blocking XREAD before publishing.
	time.Sleep(150 * time.Millisecond)
	entryID, err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{"event": "worker.ready"},
	}).Result()
	if err != nil {
		t.Fatal("XADD to wake readers:", err)
	}

	for range readers {
		select {
		case err := <-errors:
			t.Fatalf("blocking XREAD failed: %v", err)
		case response := <-results:
			if len(response.Messages) != 1 || response.Messages[0].ID != entryID {
				t.Fatalf("XREAD response = %#v, want entry %s", response, entryID)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for blocking readers: %v", ctx.Err())
		}
	}

	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer timeoutCancel()
	started := time.Now()
	_, err = client.XRead(timeoutCtx, &redis.XReadArgs{
		Streams: []string{testKey("timeout"), "$"},
		Count:   1,
		Block:   120 * time.Millisecond,
	}).Result()
	if err != redis.Nil {
		t.Fatalf("timed-out XREAD error = %v, want redis.Nil", err)
	}
	if elapsed := time.Since(started); elapsed < 80*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("XREAD BLOCK timeout elapsed %s, want near 120ms", elapsed)
	}
}

func TestBlockedReaderDisconnectDoesNotBlockStream(t *testing.T) {
	stream := testKey("disconnect")
	connection, err := net.DialTimeout("tcp", serverAddress, time.Second)
	if err != nil {
		t.Fatal("dial rudis:", err)
	}
	_, err = fmt.Fprintf(connection, "*6\r\n$5\r\nXREAD\r\n$5\r\nBLOCK\r\n$1\r\n0\r\n$7\r\nSTREAMS\r\n$%d\r\n%s\r\n$1\r\n$\r\n", len(stream), stream)
	if err != nil {
		_ = connection.Close()
		t.Fatal("write blocking XREAD:", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := connection.Close(); err != nil {
		t.Fatal("close blocked client:", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id, err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{"event": "after-disconnect"},
	}).Result()
	if err != nil {
		t.Fatalf("XADD after blocked-client disconnect failed: %v", err)
	}
	entries, err := client.XRead(ctx, &redis.XReadArgs{
		Streams: []string{stream, "0-0"},
		Count:   1,
	}).Result()
	if err != nil || len(entries) != 1 || len(entries[0].Messages) != 1 || entries[0].Messages[0].ID != id {
		t.Fatalf("XREAD after disconnect = (%#v, %v), want the new entry %s", entries, err, id)
	}
}

func TestStreamConcurrentXAddAndXReadSmoke(t *testing.T) {
	const (
		producerCount      = 4
		entriesPerProducer = 100
		readerCount        = 2
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream := testKey("concurrent")
	var totalRead atomic.Int64
	var readers sync.WaitGroup
	readerErrors := make(chan error, readerCount)
	started := time.Now()

	for range readerCount {
		readers.Add(1)
		go func() {
			defer readers.Done()
			var received int
			lastID := "0-0"
			for received < producerCount*entriesPerProducer {
				response, err := client.XRead(ctx, &redis.XReadArgs{
					Streams: []string{stream, lastID},
					Count:   64,
					Block:   100 * time.Millisecond,
				}).Result()
				if err == redis.Nil {
					continue
				}
				if err != nil {
					readerErrors <- err
					return
				}
				for _, streamResult := range response {
					for _, message := range streamResult.Messages {
						lastID = message.ID
						received++
						totalRead.Add(1)
					}
				}
			}
		}()
	}

	// Let both readers enter XREAD before producers begin publishing.
	time.Sleep(100 * time.Millisecond)
	var producers sync.WaitGroup
	producerErrors := make(chan error, producerCount)
	for producer := range producerCount {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for sequence := range entriesPerProducer {
				if err := client.XAdd(ctx, &redis.XAddArgs{
					Stream: stream,
					Values: map[string]interface{}{
						"producer": strconv.Itoa(producer),
						"sequence": strconv.Itoa(sequence),
					},
				}).Err(); err != nil {
					producerErrors <- err
					return
				}
			}
		}()
	}
	producersDone := make(chan struct{})
	go func() {
		producers.Wait()
		close(producersDone)
	}()
	select {
	case err := <-producerErrors:
		t.Fatalf("concurrent XADD failed: %v", err)
	case <-producersDone:
	case <-ctx.Done():
		t.Fatalf("concurrent XADD timed out: %v", ctx.Err())
	}

	readersDone := make(chan struct{})
	go func() {
		readers.Wait()
		close(readersDone)
	}()
	select {
	case err := <-readerErrors:
		t.Fatalf("concurrent XREAD failed: %v", err)
	case <-readersDone:
	case <-ctx.Done():
		t.Fatalf("concurrent XREAD timed out: %v", ctx.Err())
	}

	if totalRead.Load() != int64(readerCount*producerCount*entriesPerProducer) {
		t.Fatalf("concurrent readers consumed %d entries, want %d", totalRead.Load(), readerCount*producerCount*entriesPerProducer)
	}
	elapsed := time.Since(started)
	t.Logf("stream smoke completed %d XADD and %d XREAD entry deliveries in %s (%.0f published events/s)",
		producerCount*entriesPerProducer,
		totalRead.Load(),
		elapsed,
		float64(producerCount*entriesPerProducer)/elapsed.Seconds(),
	)
}

func BenchmarkConcurrentXAdd(b *testing.B) {
	stream := testKey("benchmark")
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := client.XAdd(ctx, &redis.XAddArgs{
				Stream: stream,
				MaxLen: 10_000,
				Approx: true,
				Values: map[string]interface{}{"event": "worker.status"},
			}).Err(); err != nil {
				b.Errorf("XADD failed: %v", err)
				return
			}
		}
	})
}

func BenchmarkConcurrentXRead(b *testing.B) {
	stream := testKey("benchmark-read")
	ctx := context.Background()
	expectedID, err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{"event": "worker.ready"},
	}).Result()
	if err != nil {
		b.Fatal("seed stream entry:", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			streams, err := client.XRead(ctx, &redis.XReadArgs{
				Streams: []string{stream, "0-0"},
				Count:   1,
			}).Result()
			if err != nil {
				b.Errorf("XREAD failed: %v", err)
				return
			}
			if len(streams) != 1 || len(streams[0].Messages) != 1 || streams[0].Messages[0].ID != expectedID {
				b.Errorf("XREAD returned %#v, want the seeded entry %s", streams, expectedID)
				return
			}
		}
	})
}

func startRudis(binary string) (string, *exec.Cmd, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		return "", nil, err
	}

	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", nil, err
	}
	process := exec.Command(binary, "--host", "127.0.0.1", "--port", port, "--shards", "4", "--disable-admin")
	process.Stdout = os.Stdout
	process.Stderr = os.Stderr
	if err := process.Start(); err != nil {
		return "", nil, err
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		connection, dialErr := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if dialErr == nil {
			_ = connection.Close()
			return address, process, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = process.Process.Kill()
	_, _ = process.Process.Wait()
	return "", nil, fmt.Errorf("rudis did not listen on %s before timeout", address)
}

func waitForRedis(ctx context.Context, client *redis.Client) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func stopRudis() {
	if serverProcess == nil || serverProcess.Process == nil {
		return
	}
	_ = serverProcess.Process.Signal(os.Interrupt)
	done := make(chan error, 1)
	go func() {
		done <- serverProcess.Wait()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = serverProcess.Process.Kill()
		<-done
	}
}

func testKey(suffix string) string {
	return fmt.Sprintf("compat:%s:%d", suffix, time.Now().UnixNano())
}

func streamIDLess(left, right string) bool {
	leftParts := strings.SplitN(left, "-", 2)
	rightParts := strings.SplitN(right, "-", 2)
	if len(leftParts) != 2 || len(rightParts) != 2 {
		return false
	}
	leftMS, leftErr := strconv.ParseUint(leftParts[0], 10, 64)
	leftSeq, leftSeqErr := strconv.ParseUint(leftParts[1], 10, 64)
	rightMS, rightErr := strconv.ParseUint(rightParts[0], 10, 64)
	rightSeq, rightSeqErr := strconv.ParseUint(rightParts[1], 10, 64)
	if leftErr != nil || leftSeqErr != nil || rightErr != nil || rightSeqErr != nil {
		return false
	}
	return leftMS < rightMS || (leftMS == rightMS && leftSeq < rightSeq)
}
