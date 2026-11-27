package smart

import (
	"testing"
	"time"
)

func TestFreshPriorRejectsExpiredOrRestored(t *testing.T) {
	rt := NewRouteTable(20)
	rt.UpdateTTFB("example.com", "cdn.example.com", "p", 200)
	cutoff := time.Now().Add(-time.Minute)
	p, ok := rt.FreshSimilarTTFBPrior("example.com", "www.example.com", "p", cutoff)
	if !ok || p.Samples != 1 || p.Mean != 200 {
		t.Fatalf("current root lookup failed: %+v %v", p, ok)
	}
	if _, ok := rt.FreshSimilarTTFBPrior("example.com", "www.example.com", "p", time.Now().Add(time.Second)); ok {
		t.Fatal("expired sources remained eligible")
	}
	rt.mu.Lock()
	for _, row := range rt.rows {
		for _, dc := range row.domains() {
			for _, cell := range dc.proxies {
				cell.ttfbObservedAt = time.Time{}
			}
		}
	}
	rt.mu.Unlock()
	if _, ok := rt.FreshSimilarTTFBPrior("example.com", "www.example.com", "p", cutoff); ok {
		t.Fatal("restored observations gained a fresh timestamp")
	}
	if _, ok := rt.SimilarTTFBPrior("example.com", "www.example.com", "p"); !ok {
		t.Fatal("original risk prior changed")
	}
}
