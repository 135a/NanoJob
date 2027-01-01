package scheduler

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"nanojob/core/parser"
	"nanojob/core/registry"
	"nanojob/core/store"
)

func TestFireOnceDeduplicatesExecIDAcrossMultipleExecutors(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	registry.Init(rdb)

	var exec1Hits, exec2Hits atomic.Int32
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exec1Hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{\"code\":200}"))
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exec2Hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{\"code\":200}"))
	}))
	defer srv2.Close()

	// Register two live executors under the same app group so round-robin picks different executors.
	appName := "dedup-app"
	for _, addr := range []string{srv1.URL, srv2.URL} {
		body, _ := json.Marshal(registry.RegistryParam{
			RegistryGroup: "EXECUTOR",
			RegistryKey:   appName,
			RegistryValue: addr,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/registry", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		registry.ReceiveHeartbeat(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("register executor %s failed: %d", addr, rec.Code)
		}
	}

	ms := newMockStore()
	deduper := NewRedisDeduper(rdb, time.Hour)
	s1 := New(ms, parser.NewCronParser(), 20*time.Millisecond, 10).WithDeduper(deduper)
	s2 := New(ms, parser.NewCronParser(), 20*time.Millisecond, 10).WithDeduper(deduper)

	job := &store.JobInfo{ID: 42, AppName: appName, ExecutorHandler: "demoHandler"}
	slot := int64(1700000000)

	// Simulate duplicate dispatch of the same execID across two schedulers / two round-robin executors.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s1.fireOnce(job, slot)
	}()
	go func() {
		defer wg.Done()
		s2.fireOnce(job, slot)
	}()
	wg.Wait()

	totalHits := exec1Hits.Load() + exec2Hits.Load()
	if totalHits != 1 {
		t.Fatalf("expected same execID to trigger exactly 1 executor, got total=%d (exec1=%d, exec2=%d)",
			totalHits, exec1Hits.Load(), exec2Hits.Load())
	}
	if ms.logCount() != 1 {
		t.Fatalf("expected exactly 1 execution log for deduplicated execID, got %d", ms.logCount())
	}

	// Next slot has a new execID and must be dispatched normally.
	s1.fireOnce(job, slot+1)
	if got := exec1Hits.Load() + exec2Hits.Load(); got != 2 {
		t.Fatalf("expected next slot to trigger normally (total=2), got %d", got)
	}
}
