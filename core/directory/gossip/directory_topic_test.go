/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	lad "github.com/bbmumford/ledger"
	"github.com/bbmumford/ledger/cache"
	"github.com/bbmumford/swarm"
	"google.golang.org/protobuf/proto"
)

// fakeDirectoryNet joins fake swarm nodes: a Broadcast reaches every node's
// DirectoryTopic subscriber, the sender's own included, as a Record signed by
// the sender, which is what swarm delivers.
type fakeDirectoryNet struct {
	mu    sync.Mutex
	nodes []*fakeDirectoryNode
}

type fakeDirectoryNode struct {
	net  *fakeDirectoryNet
	id   swarm.NodeID
	mu   sync.Mutex
	subs []swarm.Subscriber
	sent [][]byte
	errs []error // what each delivery's subscriber returned
}

func (n *fakeDirectoryNet) node(id string) *fakeDirectoryNode {
	fn := &fakeDirectoryNode{net: n, id: swarm.NodeID(id)}
	n.mu.Lock()
	n.nodes = append(n.nodes, fn)
	n.mu.Unlock()
	return fn
}

func (f *fakeDirectoryNode) Broadcast(topic swarm.Topic, body []byte) error {
	f.mu.Lock()
	f.sent = append(f.sent, append([]byte(nil), body...))
	f.mu.Unlock()
	f.net.mu.Lock()
	nodes := append([]*fakeDirectoryNode(nil), f.net.nodes...)
	f.net.mu.Unlock()
	for _, n := range nodes {
		n.deliver(swarm.Record{Topic: topic, NodeID: f.id, Body: body})
	}
	return nil
}

func (f *fakeDirectoryNode) deliver(r swarm.Record) {
	f.mu.Lock()
	subs := append([]swarm.Subscriber(nil), f.subs...)
	f.mu.Unlock()
	for _, s := range subs {
		err := s(r)
		f.mu.Lock()
		f.errs = append(f.errs, err)
		f.mu.Unlock()
	}
}

func (f *fakeDirectoryNode) Subscribe(topic swarm.Topic, sub swarm.Subscriber) (swarm.Unsubscribe, error) {
	if topic != DirectoryTopic {
		return nil, errors.New("unexpected topic " + string(topic))
	}
	f.mu.Lock()
	f.subs = append(f.subs, sub)
	idx := len(f.subs) - 1
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		f.subs[idx] = func(swarm.Record) error { return nil }
		f.mu.Unlock()
	}, nil
}

func (f *fakeDirectoryNode) sentCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

func memberRecord(t *testing.T, node string, at time.Time) lad.Record {
	t.Helper()
	body, err := json.Marshal(lad.MemberRecord{Partition: "p1", NodeID: node, CreatedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	return lad.Record{Topic: lad.TopicMember, Partition: "p1", NodeID: node, Body: body, Timestamp: at}
}

func localCache(id string) *cache.DirectoryCache {
	c := cache.NewDirectoryCache()
	c.SetLocalNodeID(id)
	return c
}

func holds(c *cache.DirectoryCache, rec lad.Record) bool {
	for _, r := range c.Dump() {
		if r.Topic == rec.Topic && r.NodeID == rec.NodeID && r.Timestamp.Equal(rec.Timestamp) {
			return true
		}
	}
	return false
}

// A record this node authored reaches a peer's cache through the topic, once
// per version: the same version handed to Push again is not broadcast again,
// a newer version is, and a record another node authored is never broadcast.
func TestDirectoryPushBroadcastsEachLocalVersionOnce(t *testing.T) {
	net := &fakeDirectoryNet{}
	na, nb := net.node("node-a"), net.node("node-b")
	ca, cb := localCache("node-a"), localCache("node-b")
	pa, err := NewDirectoryPush(na, ca)
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Close()
	pb, err := NewDirectoryPush(nb, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Close()

	v1 := memberRecord(t, "node-a", seedTime)
	if err := pa.Push(v1); err != nil {
		t.Fatalf("push: %v", err)
	}
	if !holds(cb, v1) {
		t.Fatal("peer cache does not hold the pushed record")
	}
	if err := pa.Push(v1); err != nil {
		t.Fatalf("push again: %v", err)
	}
	if got := na.sentCount(); got != 1 {
		t.Fatalf("broadcasts after pushing one version twice = %d, want 1", got)
	}
	v2 := memberRecord(t, "node-a", seedTime.Add(time.Second))
	if err := pa.Push(v2); err != nil {
		t.Fatalf("push v2: %v", err)
	}
	if got := na.sentCount(); got != 2 {
		t.Fatalf("broadcasts after a newer version = %d, want 2", got)
	}
	if err := pa.Push(memberRecord(t, "node-c", seedTime)); err != nil {
		t.Fatalf("push of another node's record: %v", err)
	}
	if got := na.sentCount(); got != 2 {
		t.Fatalf("another node's record was broadcast (%d broadcasts)", got)
	}
}

// A node with no local identity broadcasts nothing: it cannot tell its own
// records from anyone else's.
func TestDirectoryPushWithoutALocalIDBroadcastsNothing(t *testing.T) {
	net := &fakeDirectoryNet{}
	na := net.node("node-a")
	p, err := NewDirectoryPush(na, cache.NewDirectoryCache())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Push(memberRecord(t, "", seedTime)); err != nil {
		t.Fatal(err)
	}
	if got := na.sentCount(); got != 0 {
		t.Fatalf("broadcasts = %d, want 0", got)
	}
}

// A broadcast record about another node is refused with ErrDirectoryOrigin and
// leaves the cache as it was; one that does not decode is refused too.
func TestDirectoryPushRefusesARecordItsBroadcasterDidNotAuthor(t *testing.T) {
	net := &fakeDirectoryNet{}
	nb := net.node("node-b")
	forger := net.node("node-x")
	cb := localCache("node-b")
	pb, err := NewDirectoryPush(nb, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Close()

	forged := memberRecord(t, "node-a", seedTime)
	body, err := proto.Marshal(recordToProto(forged))
	if err != nil {
		t.Fatal(err)
	}
	if err := forger.Broadcast(DirectoryTopic, body); err != nil {
		t.Fatal(err)
	}
	if holds(cb, forged) {
		t.Fatal("cache applied a record its broadcaster did not author")
	}
	if len(nb.errs) != 1 || !errors.Is(nb.errs[0], ErrDirectoryOrigin) {
		t.Fatalf("subscriber results = %v, want one ErrDirectoryOrigin", nb.errs)
	}

	if err := forger.Broadcast(DirectoryTopic, []byte{0xff, 0xff, 0xff}); err != nil {
		t.Fatal(err)
	}
	if len(nb.errs) != 2 || nb.errs[1] == nil {
		t.Fatalf("an undecodable body was not refused: %v", nb.errs)
	}
}

// The node's own broadcast, which swarm delivers to its own subscribers, is
// skipped rather than applied again.
func TestDirectoryPushSkipsItsOwnBroadcast(t *testing.T) {
	net := &fakeDirectoryNet{}
	na := net.node("node-a")
	ca := localCache("node-a")
	pa, err := NewDirectoryPush(na, ca)
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Close()
	if err := pa.Push(memberRecord(t, "node-a", seedTime)); err != nil {
		t.Fatal(err)
	}
	if holds(ca, memberRecord(t, "node-a", seedTime)) {
		t.Fatal("the node applied its own broadcast to its cache")
	}
	if len(na.errs) != 1 || na.errs[0] != nil {
		t.Fatalf("own delivery results = %v, want one nil", na.errs)
	}
}

// The push remembers a bounded number of versions: past the bound the oldest
// is forgotten, so it is broadcast again when handed over again.
func TestDirectoryPushForgetsTheOldestVersionPastItsBound(t *testing.T) {
	net := &fakeDirectoryNet{}
	na := net.node("node-a")
	pa, err := NewDirectoryPush(na, localCache("node-a"))
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Close()
	for i := 0; i <= directoryPushSeen; i++ {
		if err := pa.Push(memberRecord(t, "node-a", seedTime.Add(time.Duration(i)*time.Millisecond))); err != nil {
			t.Fatal(err)
		}
	}
	if got := na.sentCount(); got != directoryPushSeen+1 {
		t.Fatalf("broadcasts = %d, want %d", got, directoryPushSeen+1)
	}
	// The newest is still remembered; the first was evicted.
	if err := pa.Push(memberRecord(t, "node-a", seedTime.Add(time.Duration(directoryPushSeen)*time.Millisecond))); err != nil {
		t.Fatal(err)
	}
	if got := na.sentCount(); got != directoryPushSeen+1 {
		t.Fatalf("the newest version was broadcast twice (%d)", got)
	}
	if err := pa.Push(memberRecord(t, "node-a", seedTime)); err != nil {
		t.Fatal(err)
	}
	if got := na.sentCount(); got != directoryPushSeen+2 {
		t.Fatalf("the evicted version was not broadcast again (%d)", got)
	}
}

// NewDirectoryPush refuses a missing node or cache.
func TestNewDirectoryPushRefusesMissingParts(t *testing.T) {
	if _, err := NewDirectoryPush(nil, cache.NewDirectoryCache()); err == nil {
		t.Fatal("nil node accepted")
	}
	if _, err := NewDirectoryPush((&fakeDirectoryNet{}).node("a"), nil); err == nil {
		t.Fatal("nil cache accepted")
	}
}

// listLedger is a lad.Ledger whose one stream carries a fixed list of records
// and then reports the ledger closed.
type listLedger struct {
	lad.Ledger
	records []lad.Record
}

func (l *listLedger) Stream(ctx context.Context, _ lad.CausalWatermark, _ []lad.Topic) (<-chan lad.Record, error) {
	ch := make(chan lad.Record, len(l.records))
	for _, r := range l.records {
		ch <- r
	}
	close(ch)
	return ch, nil
}

// The Synchronizer hands the push each record the cache accepts from the
// ledger, so a local record reaches a peer; a record the cache refuses is not
// handed over.
func TestSynchronizerHandsAcceptedRecordsToThePush(t *testing.T) {
	net := &fakeDirectoryNet{}
	na, nb := net.node("node-a"), net.node("node-b")
	ca, cb := localCache("node-a"), localCache("node-b")
	pa, err := NewDirectoryPush(na, ca)
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Close()
	pb, err := NewDirectoryPush(nb, cb)
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Close()

	good := memberRecord(t, "node-a", seedTime)
	bad := memberRecord(t, "node-a", seedTime.Add(time.Second))
	bad.Body = []byte("not a member record")
	s := NewSynchronizer(&listLedger{records: []lad.Record{bad, good}}, ca)
	s.SetDirectoryPush(pa)
	if _, err := s.syncOnce(context.Background(), lad.CausalWatermark{}, nil); err != nil {
		t.Fatalf("syncOnce: %v", err)
	}
	if !holds(cb, good) {
		t.Fatal("the accepted local record did not reach the peer")
	}
	if got := na.sentCount(); got != 1 {
		t.Fatalf("broadcasts = %d, want 1 (the refused record must not be pushed)", got)
	}
}
