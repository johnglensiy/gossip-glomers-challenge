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

var counter atomic.Uint64
var messages = map[int]struct{}{} // guaranteed unique for each message (as of 3b)
var mu sync.Mutex
var neighbors []string
var batches = make(map[string]map[int]struct{})	 // neighbors -> set of messages

const IGNORE_TOPOLOGY = true

func append_messages(vals ...int) {
    mu.Lock()
	defer mu.Unlock()
    for _, v := range vals {
		// if seen continue to next value
		if _, ok := messages[v]; ok {
			continue
		}
		messages[v] = struct{}{} 
    }
}

func removeAcked(dest string, vals ...int) {
	mu.Lock()
	defer mu.Unlock()
	for _, v := range vals {
		delete(batches[dest], v)
	}	
}

func main() {
	n := maelstrom.NewNode()

	n.Handle("echo", func(msg maelstrom.Message) error {
		// Unmarshal the message body as an loosely-typed map.
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Update the message type to return back.
		body["type"] = "echo_ok"

		// Echo the original message back with the updated message type.
		return n.Reply(msg, body)
	})

	n.Handle("generate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		body["type"] = "generate_ok"
		body["id"] = fmt.Sprintf("%s-%d", n.ID(), counter.Add(1))

		return n.Reply(msg, body)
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

		append_messages(body.Vals...)
		// add values to batches (but not needed if mesh?)

		// ack to sender node that values have been received
		return n.Reply(msg, map[string]any{"type": "gossip_ok"})
	})

	// handler for pushing values to batches
	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		val := int(body["message"].(float64))

		append_messages(val)
		// add single value to batch since this is client to server
		mu.Lock()
		for _, dest := range neighbors {
			batches[dest][val] = struct{}{}
		}
		mu.Unlock()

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

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		list := make([]int, 0, len(messages))
		for k := range messages {
			list = append(list, k)
		}
		mu.Unlock()

		body["type"] = "read_ok"
		body["messages"] = list

		return n.Reply(msg, body)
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
		if IGNORE_TOPOLOGY {
			// default to mesh topology
			neighbors = n.NodeIDs()
		} else {
			neighbors = body.Topology[n.ID()]
		}

		// init batch vals
		for _, nei := range neighbors {
			batches[nei] = map[int]struct{}{}
		}
		
		return n.Reply(msg, map[string]any{
			"type": "topology_ok",
		})
	})

	// goroutine that flushes batch at the end of every tick calling gossip handler
	// should be modular s.t. we can flush immediately (no batching)
	go func() {
		ticker := time.NewTicker(time.Millisecond*1000)
		defer ticker.Stop()
		for range ticker.C {
			for _, dest := range neighbors {
				if dest == n.ID() {	
					continue
				}
				
				// RPC gossip entire batch to neighboring nodes
				this_batch := slices.Collect(maps.Keys(batches[dest])) // cast as slice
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
						removeAcked(dest, this_batch...)
						return nil
					},
				)
				if err != nil {
					log.Printf("RPC to %s failed: %v", dest, err)
				}
			}
		}
	}()


	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
