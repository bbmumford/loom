/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

import (
	"errors"
	"fmt"
	"sync"

	lad "github.com/bbmumford/ledger"
	"github.com/bbmumford/ledger/cache"
	"github.com/bbmumford/swarm"
	"google.golang.org/protobuf/proto"
)

// DirectoryTopic is the swarm topic each node broadcasts the directory
// records it authors on. A body is one record in the encoding G1 carries
// records in (gossippb.LADRecord). The broadcast rides swarm's eager tree;
// G1 and the G4 reconcile repair whatever a broadcast misses.
const DirectoryTopic swarm.Topic = "lad.directory"

// DirectoryNode is the part of a swarm node the directory push uses:
// Broadcast to push a record along the eager tree, Subscribe to receive the
// records peers broadcast.
type DirectoryNode interface {
	swarm.Broadcaster
	Subscribe(topic swarm.Topic, sub swarm.Subscriber) (swarm.Unsubscribe, error)
}

// ErrDirectoryOrigin refuses a broadcast directory record whose NodeID is
// not the node that signed the broadcast: a node pushes only the records it
// authors, so a record about another node arriving this way is forged.
var ErrDirectoryOrigin = errors.New("gossip: directory record not authored by its broadcaster")

// directoryPushSeen bounds how many record versions the push remembers as
// already broadcast. The ledger stream the Synchronizer reads restarts from
// its start watermark, so it hands the push records it has broadcast before.
const directoryPushSeen = 4096

// DirectoryPush broadcasts the directory records this node authors on
// DirectoryTopic and applies the records peers broadcast there to the
// directory cache.
type DirectoryPush struct {
	node  DirectoryNode
	cache *cache.DirectoryCache
	unsub swarm.Unsubscribe

	mu    sync.Mutex
	seen  map[string]struct{}
	order []string // FIFO of seen keys, len <= directoryPushSeen
}

// NewDirectoryPush subscribes to DirectoryTopic on node and returns the push
// that broadcasts c's local records. Close unsubscribes.
func NewDirectoryPush(node DirectoryNode, c *cache.DirectoryCache) (*DirectoryPush, error) {
	if node == nil || c == nil {
		return nil, errors.New("gossip: directory push needs a swarm node and a cache")
	}
	p := &DirectoryPush{node: node, cache: c, seen: make(map[string]struct{})}
	unsub, err := node.Subscribe(DirectoryTopic, p.receive)
	if err != nil {
		return nil, fmt.Errorf("gossip: subscribe %s: %w", DirectoryTopic, err)
	}
	p.unsub = unsub
	return p, nil
}

// Push broadcasts rec when this node authored it (its NodeID is the cache's
// local node ID) and this version of it has not been broadcast yet. Any
// other record is skipped with a nil error.
func (p *DirectoryPush) Push(rec lad.Record) error {
	local := p.cache.LocalNodeID()
	if local == "" || rec.NodeID != local {
		return nil
	}
	if !p.markSeen(directoryRecordKey(rec)) {
		return nil
	}
	body, err := proto.Marshal(recordToProto(rec))
	if err != nil {
		return fmt.Errorf("gossip: encode directory record: %w", err)
	}
	return p.node.Broadcast(DirectoryTopic, body)
}

// Close stops receiving peers' broadcasts.
func (p *DirectoryPush) Close() {
	if p.unsub != nil {
		p.unsub()
	}
}

// receive applies one broadcast record through the cache's Apply, so the
// cache's topic ACL decides it as it decides any record from a peer. The
// node's own broadcast, which swarm also delivers locally, is already held.
func (p *DirectoryPush) receive(r swarm.Record) error {
	if string(r.NodeID) == p.cache.LocalNodeID() {
		return nil
	}
	rec, err := decodeRecord(r.Body)
	if err != nil {
		return fmt.Errorf("gossip: decode directory record from %s: %w", r.NodeID, err)
	}
	if rec.NodeID != string(r.NodeID) {
		return fmt.Errorf("%w: record of %q broadcast by %q", ErrDirectoryOrigin, rec.NodeID, r.NodeID)
	}
	return p.cache.Apply(rec)
}

// markSeen records key and reports whether it was new, evicting the oldest
// key past directoryPushSeen.
func (p *DirectoryPush) markSeen(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.seen[key]; ok {
		return false
	}
	if len(p.order) >= directoryPushSeen {
		delete(p.seen, p.order[0])
		p.order = p.order[1:]
	}
	p.seen[key] = struct{}{}
	p.order = append(p.order, key)
	return true
}

// directoryRecordKey names one version of a record. Seq and LamportClock sit
// beside the timestamp because two records of one (topic, partition, node)
// written in the same nanosecond during a burst of updates would otherwise
// share a key, and the later one would never be broadcast.
func directoryRecordKey(rec lad.Record) string {
	return fmt.Sprintf("%s:%s:%s:%d:%d:%d",
		rec.Topic, rec.Partition, rec.NodeID,
		rec.Timestamp.UnixNano(), rec.Seq, rec.LamportClock)
}
