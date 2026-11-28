package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPresenceBroadcastLatencyUnder5ms(t *testing.T) {
	backend := newFakePubSub()
	hub := NewHub(nil)
	defer hub.Close()
	bridge := NewPubSubBridge(backend, hub, nil)
	hub.SetPresencePublisher(bridge)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go bridge.Run(ctx)

	wsHandler := NewWSHandler(hub, nil, nil)

	const (
		wsID         = "ws-bench"
		brID         = "br-bench"
		isolatedBrID = "br-isolated"
		healthyCount = 20
		isolatedCnt  = 5
		totalMoves   = 100
	)

	type wsPeer struct {
		clientConn net.Conn
		reader     *bufio.Reader
	}

	connectPeer := func(userID, branch string) *wsPeer {
		sConn, cConn := net.Pipe()
		go wsHandler.ServeConn(ctx, sConn, nil, wsID, branch, testUser(userID, userID))
		r := bufio.NewReader(cConn)
		// Drain initial PRESENCE_STATE
		_, _, err := readWSMessage(r, false, maxPayloadBytes, nil)
		if err != nil {
			t.Fatalf("initial PRESENCE_STATE failed for %s: %v", userID, err)
		}
		return &wsPeer{clientConn: cConn, reader: r}
	}

	// Sender + 20 healthy receivers in (wsID, brID)
	sender := connectPeer("u-sender", brID)
	defer sender.clientConn.Close()

	receivers := make([]*wsPeer, healthyCount)
	for i := 0; i < healthyCount; i++ {
		receivers[i] = connectPeer(fmt.Sprintf("u-recv-%02d", i), brID)
		defer receivers[i].clientConn.Close()
	}

	// 1 stalled slow client (never reads after join -> fills send queue)
	slowServer, slowClient := net.Pipe()
	defer slowClient.Close()
	go wsHandler.ServeConn(ctx, slowServer, nil, wsID, brID, testUser("u-slow", "u-slow"))

	// 5 isolated clients in another branch
	isolated := make([]*wsPeer, isolatedCnt)
	var isolatedLeaks atomic.Int32
	for i := 0; i < isolatedCnt; i++ {
		isolated[i] = connectPeer(fmt.Sprintf("u-iso-%02d", i), isolatedBrID)
		defer isolated[i].clientConn.Close()
	}

	// Drain join bursts on sender & healthy receivers before starting latency measurements
	drainRoom := func(p *wsPeer) {
		for {
			_ = p.clientConn.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
			_, _, err := readWSMessage(p.reader, false, maxPayloadBytes, nil)
			if err != nil {
				_ = p.clientConn.SetReadDeadline(time.Time{})
				return
			}
		}
	}
	drainRoom(sender)
	for _, r := range receivers {
		drainRoom(r)
	}
	for _, iso := range isolated {
		drainRoom(iso)
		go func(p *wsPeer) {
			for {
				op, raw, err := readWSMessage(p.reader, false, maxPayloadBytes, nil)
				if err != nil {
					return
				}
				if op == opText {
					var ev struct {
						Type string `json:"type"`
					}
					if json.Unmarshal(raw, &ev) == nil && ev.Type == EventCursorMove {
						isolatedLeaks.Add(1)
					}
				}
			}
		}(iso)
	}

	// Track per-sequence send timestamps and receiver latencies without artificial pipe-backlog distortion
	var sendTimes [totalMoves]atomic.Int64
	var roundMu sync.Mutex
	var roundDone atomic.Int32
	roundNotify := make(chan struct{}, totalMoves)

	var mu sync.Mutex
	latencies := make([]time.Duration, 0, totalMoves*healthyCount)
	var recvWG sync.WaitGroup
	recvWG.Add(healthyCount)

	for _, r := range receivers {
		go func(p *wsPeer) {
			defer recvWG.Done()
			got := 0
			for got < totalMoves {
				op, raw, err := readWSMessage(p.reader, false, maxPayloadBytes, nil)
				if err != nil {
					return
				}
				if op != opText {
					continue
				}
				var ev PresenceEvent
				if err := json.Unmarshal(raw, &ev); err != nil || ev.Type != EventCursorMove {
					continue
				}
				seq := int(ev.X)
				if seq >= 0 && seq < totalMoves {
					d := time.Since(time.Unix(0, sendTimes[seq].Load()))
					mu.Lock()
					latencies = append(latencies, d)
					mu.Unlock()
					got++
					if roundDone.Add(1) == healthyCount {
						roundMu.Lock()
						roundDone.Store(0)
						roundMu.Unlock()
						select {
						case roundNotify <- struct{}{}:
						default:
						}
					}
				}
			}
		}(r)
	}

	for i := 0; i < totalMoves; i++ {
		payload := []byte(fmt.Sprintf(`{"type":"CURSOR_MOVE","x":%d,"y":%d,"focused_node_id":"node-1"}`, i, i*2))
		sendTimes[i].Store(time.Now().UnixNano())
		if err := writeClientMaskedFrame(sender.clientConn, opText, payload); err != nil {
			t.Fatalf("sender write failed at %d: %v", i, err)
		}
		select {
		case <-roundNotify:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for round %d deliveries", i)
		}
	}

	doneCh := make(chan struct{})
	go func() {
		recvWG.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for healthy receivers (got %d/%d deliveries)", len(latencies), totalMoves*healthyCount)
	}

	if leaks := isolatedLeaks.Load(); leaks != 0 {
		t.Fatalf("detected %d leaked CURSOR_MOVE frames in isolated branch", leaks)
	}
	if len(latencies) != totalMoves*healthyCount {
		t.Fatalf("expected %d latency samples, got %d", totalMoves*healthyCount, len(latencies))
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[len(latencies)/2]
	p99 := latencies[(len(latencies)*99)/100]
	maxLat := latencies[len(latencies)-1]

	t.Logf("Presence broadcast latency (%d deliveries across %d healthy clients + 1 stalled): p50=%v p99=%v max=%v",
		len(latencies), healthyCount, p50, p99, maxLat)

	if p99 >= 5*time.Millisecond {
		t.Fatalf("presence broadcast p99 latency %v exceeded 5ms SLA", p99)
	}
}

func BenchmarkPresenceBroadcast(b *testing.B) {
	for _, roomSize := range []int{10, 50, 100} {
		b.Run(fmt.Sprintf("HubFanOut_%d_Clients", roomSize), func(b *testing.B) {
			hub := NewHub(nil)
			defer hub.Close()

			sender := NewClient("ws-b", "br-b", testUser("u-sender", "sender"), 256)
			hub.Register(sender)
			<-sender.SendChan()

			clients := make([]*Client, roomSize)
			stopDrain := make(chan struct{})
			var drainWG sync.WaitGroup
			for i := 0; i < roomSize; i++ {
				c := NewClient("ws-b", "br-b", testUser(fmt.Sprintf("u-%d", i), "user"), 256)
				clients[i] = c
				hub.Register(c)
				<-c.SendChan()
				drainWG.Add(1)
				go func(cl *Client) {
					defer drainWG.Done()
					for {
						select {
						case <-stopDrain:
							return
						case <-cl.Done():
							return
						case <-cl.SendChan():
						}
					}
				}(c)
			}
			// Drain initial joins from sender
			for len(sender.SendChan()) > 0 {
				<-sender.SendChan()
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hub.HandleCursorMove(sender, float64(i), float64(i), "node-1")
			}
			b.StopTimer()
			close(stopDrain)
			drainWG.Wait()
		})
	}

	b.Run("EndToEnd_NetPipe_WS_CursorMove", func(b *testing.B) {
		hub := NewHub(nil)
		defer hub.Close()
		wsHandler := NewWSHandler(hub, nil, nil)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sSender, cSender := net.Pipe()
		defer cSender.Close()
		go wsHandler.ServeConn(ctx, sSender, nil, "ws-e2e", "br-e2e", testUser("u-s", "sender"))
		rSender := bufio.NewReader(cSender)
		_, _, _ = readWSMessage(rSender, false, maxPayloadBytes, nil)

		sRecv, cRecv := net.Pipe()
		defer cRecv.Close()
		go wsHandler.ServeConn(ctx, sRecv, nil, "ws-e2e", "br-e2e", testUser("u-r", "recv"))
		rRecv := bufio.NewReader(cRecv)
		_, _, _ = readWSMessage(rRecv, false, maxPayloadBytes, nil)    // PRESENCE_STATE
		_, _, _ = readWSMessage(rSender, false, maxPayloadBytes, nil) // PRESENCE_JOIN

		payload := []byte(`{"type":"CURSOR_MOVE","x":10,"y":20,"focused_node_id":"n1"}`)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := writeClientMaskedFrame(cSender, opText, payload); err != nil {
				b.Fatal(err)
			}
			if _, _, err := readWSMessage(rRecv, false, maxPayloadBytes, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
	})
}
