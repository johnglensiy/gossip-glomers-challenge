package main

import (
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

const IGNORE_TOPOLOGY = true
const BATCH_THRESHOLD = 0	// max vals before triggering gossip, set to 1 to gossip value immediately
// const MAX_VALS_RPC = 0	// max vals allowed in RPC send

type server struct {
	n			*maelstrom.Node
	mu			sync.Mutex

	counter		atomic.Uint64
	messages	map[int]struct{}
	neighbors	[]string
	pending 	map[string]map[int]struct{}		// neighbors -> messages yet to be flushed
	unacked 	map[string]map[int]struct{} 	// neighbors -> messages that have been tried, yet unacked
	kick		chan struct{}					// signals flush loop to flush now (buffer of 1 coalesces kicks)
}

func newServer(n *maelstrom.Node) *server {
	return &server{
		n:        n,
		messages: make(map[int]struct{}),
		pending:  make(map[string]map[int]struct{}),
		unacked:  make(map[string]map[int]struct{}),
		kick:     make(chan struct{}, 1),
	}
}

func (s *server) addMessages(vals ...int) []int {
    s.mu.Lock()
	defer s.mu.Unlock()
	var unseen []int
    for _, v := range vals {
		// if seen continue to next value
		if _, ok := s.messages[v]; ok {
			continue
		}
		unseen = append(unseen, v)
		s.messages[v] = struct{}{} 
    }
	return unseen
}

func (s *server) addMessagesToPending(dest string, vals ...int) bool {
	var flushEarly bool
	for _, val := range vals {
		s.pending[dest][val] = struct{}{}
		if BATCH_THRESHOLD > 0 && len(s.pending[dest]) >= BATCH_THRESHOLD {
			flushEarly = true
		}
	}
	return flushEarly
}

func (s *server) removeFromUnacked(dest string, vals ...int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range vals {
		delete(s.unacked[dest], v)
	}
}

func (s *server) flush(retry bool) {
	// build each neighbor's batch under the lock, send after releasing it
	toSend := make(map[string][]int)

	s.mu.Lock()
	for _, nei := range s.neighbors {
		vals := slices.Collect(maps.Keys(s.pending[nei]))
		if retry {
			// also resend everything still awaiting an ack
			vals = slices.Concat(vals, slices.Collect(maps.Keys(s.unacked[nei])))
		}
		if len(vals) == 0 {
			continue
		}

		// move pending to unacked: they're about to be in flight
		for v := range s.pending[nei] {
			s.unacked[nei][v] = struct{}{}
		}
		clear(s.pending[nei])

		toSend[nei] = vals
	}
	s.mu.Unlock()

	for nei, vals := range toSend {
		err := s.n.RPC(nei, map[string]any{
			"type": "gossip",
			"vals": vals,
		},
			// successful reply clears vals from unacked
			func(reply maelstrom.Message) error {
				if err := reply.RPCError(); err != nil {
					return nil // vals stay in unacked, next tick retries
				}
				s.removeFromUnacked(nei, vals...)
				return nil
			},
		)
		if err != nil {
			log.Printf("gossip to %s failed: %v", nei, err)
		}
	}
}

func main() {
	n := maelstrom.NewNode()
	s := newServer(n)

	n.Handle("init", func(msg maelstrom.Message) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.neighbors = nil
		for _, nei := range n.NodeIDs() {
			if nei == n.ID() {
				continue
			}
			s.neighbors = append(s.neighbors, nei)
			s.pending[nei] = map[int]struct{}{}
			s.unacked[nei] = map[int]struct{}{}
		}
		return nil
	})

	n.Handle("echo", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// testing wants mutated msg
		body["type"] = "echo_ok"

		return n.Reply(msg, body)
	})

	n.Handle("generate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		return n.Reply(msg, map[string]any{
			"type": "generate_ok",
			"id": fmt.Sprintf("%s-%d", n.ID(), s.counter.Add(1)),
		})
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		// var body map[string]any
		var body struct {
			Topology map[string][]string `json:"topology"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// init neighbors
		s.mu.Lock()
		defer s.mu.Unlock()
		if !IGNORE_TOPOLOGY {
			s.neighbors = body.Topology[n.ID()]
		}

		// init batch vals
		for _, nei := range s.neighbors {
			if nei == n.ID() {
				continue
			}
			s.pending[nei] = map[int]struct{}{}
			s.unacked[nei] = map[int]struct{}{}
		}

		return n.Reply(msg, map[string]any{
			"type": "topology_ok",
		})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		s.mu.Lock()
		// copy messages
		msg_list := slices.AppendSeq(make([]int, 0, len(s.messages)), maps.Keys(s.messages))
		s.mu.Unlock()

		return n.Reply(msg, map[string]any{
			"type": "read_ok",
			"messages": msg_list,
		})
	})

	// handler for pushing values to pending
	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		val := int(body["message"].(float64))

		s.addMessages(val)
		// add single value to batches since this is client to server
		s.mu.Lock()
		var flushEarly bool
		for _, dest := range s.neighbors {
			if s.addMessagesToPending(dest, val) {
				flushEarly = true
			}
		}

		if flushEarly {
			select {
				case s.kick <-struct{}{}:
				default:
			}
		}
		s.mu.Unlock()

		// for each neighbor add this message to batch
		// for _, dest := range neighbors {
		// 	if dest == msg.Src || dest == n.ID() {
		// 		continue
		// 	}
		// 	go func(dest string) {
		// 		var retry_count = 0
		// 		for {
		// 			ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
		// 			_, err := n.SyncRPC(ctx, dest, map[string]any{
		// 				"type":    "broadcast",
		// 				"message": val,
		// 			})
		// 			cancel()
		// 			if err == nil {
		// 				break
		// 			}
		// 			retry_count++
		// 			log.Printf("%s -> %s rpc failed: %v (retry #%d)", n.ID(), dest, err, retry_count)
    	// 			time.Sleep(100 * time.Millisecond)
		// 		}
		// 	}(dest)
		// }

		// do not stop broadcasting until we've received all acks
		// only responsible for directly adjacent neighbors

		return n.Reply(msg, map[string]any{
			"type": "broadcast_ok",
		})
	})

	// handler for server to server broadcasting
	n.Handle("gossip", func(msg maelstrom.Message) error {
		var body struct {
			Vals []int `json:"vals"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		unseenVals := s.addMessages(body.Vals...)
		// propogate values but only when not using mesh
		if !IGNORE_TOPOLOGY {
			s.mu.Lock()
			var flushEarly bool
			for _, dest := range s.neighbors {
				if msg.Src == dest {
					continue
				}
				if s.addMessagesToPending(dest, unseenVals...) {
					flushEarly = true
				}
			}

			if flushEarly {
				select {
					case s.kick <-struct{}{}:
					default:	// ensure we have non-blocking code inside lock
				}
			}
			s.mu.Unlock()
		}

		// ack to sender node that values have been received
		return n.Reply(msg, map[string]any{"type": "gossip_ok"})
	})

	// goroutine flusher v2: flush batch either at tick or overflow of batch_threshold
	// tick flushes both pending and unacked -> retry interval essentially tick length
	// overflow flushes only pending -> avoiding resending unacked messages
	go func() {
		ticker := time.NewTicker(time.Millisecond*700)
		defer ticker.Stop()
		var retry bool

		for {
			select {
				case <-ticker.C:
					retry = true
				case <-s.kick:
					retry = false
			}
			s.flush(retry)
		}
	}()

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
