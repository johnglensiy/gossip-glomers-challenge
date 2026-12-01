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
const BATCH_THRESHOLD = 1	// max vals before triggering gossip, set to 1 to gossip value immediately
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

func (s *server) appendMessages(vals ...int) {
    s.mu.Lock()
	defer s.mu.Unlock()
    for _, v := range vals {
		// if seen continue to next value
		if _, ok := s.messages[v]; ok {
			continue
		}
		s.messages[v] = struct{}{} 
    }
}

func (s *server) removeAcked(dest string, vals ...int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range vals {
		delete(s.pending[dest], v)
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

	// handler for server to server broadcasting
	// assumes mesh topology so every node is a neighbor
	n.Handle("gossip", func(msg maelstrom.Message) error {
		var body struct {
			Vals []int `json:"vals"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		s.appendMessages(body.Vals...)
		// add values to pending (but not needed if mesh?)

		// ack to sender node that values have been received
		return n.Reply(msg, map[string]any{"type": "gossip_ok"})
	})

	// handler for pushing values to pending
	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		val := int(body["message"].(float64))

		s.appendMessages(val)
		// add single value to batches since this is client to server
		s.mu.Lock()
		for _, dest := range s.neighbors {
			s.pending[dest][val] = struct{}{}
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

	// goroutine that flushes batch at the end of every tick calling gossip handler
	// should be modular s.t. we can flush immediately (no batching)
	go func() {
		ticker := time.NewTicker(time.Millisecond*1000)
		defer ticker.Stop()
		for range ticker.C {
			for _, dest := range s.neighbors {
				if dest == n.ID() {	
					continue
				}
				
				// RPC gossip entire batch to neighboring nodes
				this_batch := slices.Collect(maps.Keys(s.pending[dest])) // cast as slice
				err := n.RPC(dest, map[string]any{
						"type": "gossip",
						"vals": this_batch,
					}, 
					// handler that removes acked values from batch
					func(reply maelstrom.Message) error {
						// runs later, when nb's reply arrives
						if err := reply.RPCError(); err != nil {
							log.Printf("gossip to %s failed: %v", dest, err)
							return nil // keep pending, resend next tick
						}
						s.removeAcked(dest, this_batch...)
						return nil
					},
				)
				if err != nil {
					log.Printf("RPC to %s failed: %v", dest, err)
				}
			}
		}
	}()

	// goroutine v2: flush batch either at tick or overflow of batch_threshold
	// tick flushes both pending and unacked -> retry interval essentially tick length
	// overflow flushes only pending -> avoiding resending unacked messages

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
