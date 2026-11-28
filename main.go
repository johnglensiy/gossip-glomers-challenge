package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

var counter atomic.Uint64
var messages = map[int]struct{}{} // guaranteed unique for each message (as of 3b)
var mu sync.Mutex
var neighbors []string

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

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		val := int(body["message"].(float64))

		// check if msgID was seen
		mu.Lock()
		if _, ok := messages[val]; ok {
			// was seen so do not broadcast
			mu.Unlock()
			return nil
		}

		// add to node's messages
		messages[val] = struct{}{}
		mu.Unlock()

		delete(body, "message")
		body["type"] = "broadcast_ok"

		for _, dest := range neighbors {
			if dest == msg.Src || dest == n.ID() {
				continue
			}
			go func(dest string) {
				var retry_count = 0
				for {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
					_, err := n.SyncRPC(ctx, dest, map[string]any{
						"type":    "broadcast",
						"message": val,
					})
					cancel()
					if err == nil {
						break
					}
					retry_count++
					log.Printf("%s -> %s rpc failed: %v (retry #%d)", n.ID(), dest, err, retry_count)
    				time.Sleep(100 * time.Millisecond)
				}
			}(dest)

			// no retry
			// n.RPC(dest,map[string]any{
			// 	"type":    "broadcast",
			// 	"message": val,
			// }, func(reply maelstrom.Message) error {
			// 	return nil // peer acked; ignore for now
			// })
		}

		// do not stop broadcasting until we've received all acks
		// only responsible for directly adjacent neighbors
		return n.Reply(msg, body)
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

		neighbors = body.Topology[n.ID()]
		// delete(body, "Topology")
		// body["type"] = "topology_ok"

		return n.Reply(msg, map[string]any{
			"type": "topology_ok",
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
