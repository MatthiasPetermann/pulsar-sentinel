package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//
// ==========================================
// CLI FLAGS
// ==========================================
//

var (
	flagPriority        int
	flagPort            int
	flagHTTPPort        int
	flagHeartbeat       time.Duration
	flagTimeout         time.Duration
	flagGrace           time.Duration
	flagCooldown        time.Duration
	flagFenceTick       time.Duration
	flagQuorumSize      int
	flagMulticast       string
	flagHealthURL       string
	flagDebug           bool
)

func init() {
	flag.IntVar(&flagPriority, "priority", -1, "Node priority (1 = highest) [REQUIRED]")
	flag.IntVar(&flagPort, "port", 3001, "UDP port for heartbeats")
	flag.IntVar(&flagHTTPPort, "http-port", 3000, "HTTP port for metrics & health endpoint")

	flag.DurationVar(&flagHeartbeat, "heartbeat-interval", 5*time.Second, "Interval between heartbeats")
	flag.DurationVar(&flagTimeout, "timeout", 15*time.Second, "Max age of heartbeat before node considered dead")
	flag.DurationVar(&flagGrace, "grace-period", 20*time.Second, "How long an unhealthy state must persist before fencing")
	flag.DurationVar(&flagCooldown, "fencing-cooldown", 60*time.Second, "Cooldown between fencing actions")
	flag.DurationVar(&flagFenceTick, "fence-tick", 5*time.Second, "Evaluation interval for fencing loop")

	flag.IntVar(&flagQuorumSize, "quorum-size", 2, "Minimum healthy nodes per priority group")
	flag.StringVar(&flagMulticast, "multicast", "", "Multicast group (e.g. 239.0.0.1). If empty, broadcast is used")
	flag.StringVar(&flagHealthURL, "healthcheck", "http://localhost:8080/admin/v2/brokers/health", "Healthcheck URL")
	flag.BoolVar(&flagDebug, "debug", false, "Enable debug logging")
}

//
// ==========================================
// DATA STRUCTURES
// ==========================================
//

type HeartbeatData struct {
	Priority int  `json:"priority"`
	Healthy  bool `json:"healthy"`
}

type Message struct {
	Type string        `json:"type"`
	Node string        `json:"node"`
	TS   int64         `json:"ts"`
	Data HeartbeatData `json:"data"`
}

type Metrics struct {
	BrokerHealthy prometheus.Gauge
	GroupNodes    *prometheus.GaugeVec
	FencingActive prometheus.Gauge
}

func newMetrics() Metrics {
	return Metrics{
		BrokerHealthy: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "sentinel_broker_healthy",
			Help: "Health of local broker (1=ok,0=fail)",
		}),
		GroupNodes: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "sentinel_group_nodes",
			Help: "Healthy nodes per priority group",
		}, []string{"priority"}),
		FencingActive: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "sentinel_fencing_active",
			Help: "Whether fencing is currently active (1/0)",
		}),
	}
}

type peerInfo struct {
	hb HeartbeatData
	ts int64
}

type State struct {
	mu sync.Mutex

	priority        int
	quorumSize      int
	timeout         time.Duration
	grace           time.Duration
	cooldown        time.Duration
	lastFence       *time.Time
	unhealthySince  *time.Time

	brokerHealthy bool
	activeGroup   *int
	hasMyQuorum   bool

	healthURL string
	peers     map[string]peerInfo
	metrics   Metrics

	fenceCmd string
}

func newState(prio, quorum int, timeout, grace, cooldown time.Duration, url string, m Metrics) *State {
	return &State{
		priority:   prio,
		quorumSize: quorum,
		timeout:    timeout,
		grace:      grace,
		cooldown:   cooldown,
		healthURL:  url,
		metrics:    m,
		peers:      make(map[string]peerInfo),
		fenceCmd:   getenvDefault("FENCE_COMMAND", "true"),
	}
}

func getenvDefault(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

//
// ==========================================
// UDP HEARTBEAT
// ==========================================
//

func (s *State) updatePeer(node string, data HeartbeatData, ts int64) {
	s.mu.Lock()
	s.peers[node] = peerInfo{hb: data, ts: ts}
	s.mu.Unlock()
}

func (s *State) countHealthy() map[int]int {
	now := time.Now().Unix()
	counts := make(map[int]int)
	s.mu.Lock()
	for _, v := range s.peers {
		if now-v.ts < int64(s.timeout.Seconds()) && v.hb.Healthy {
			counts[v.hb.Priority]++
		}
	}
	s.mu.Unlock()
	return counts
}

func sendMessage(conn *net.UDPConn, addr *net.UDPAddr, msg *Message) {
	data, _ := json.Marshal(msg)
	_, _ = conn.WriteToUDP(data, addr)
}

func listenHeartbeats(conn *net.UDPConn, st *State) {
	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			continue
		}
		var msg Message
		if err := json.Unmarshal(buf[:n], &msg); err != nil {
			continue
		}
		if msg.Type == "heartbeat" {
			st.updatePeer(msg.Node, msg.Data, msg.TS)
		}
	}
}

//
// ==========================================
// HEALTH + QUORUM
// ==========================================
//

func (s *State) checkBrokerHealth() bool {
	req, _ := http.NewRequest("GET", s.healthURL, nil)
	if jwt := os.Getenv("JWT_TOKEN"); jwt != "" {
		req.Header.Set("Authorization", "Bearer "+jwt)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func (s *State) quorumLoop() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()

	for range t.C {
		counts := s.countHealthy()
		s.metrics.GroupNodes.Reset()

		for p, cnt := range counts {
			s.metrics.GroupNodes.WithLabelValues(fmt.Sprintf("%d", p)).Set(float64(cnt))
		}

		// Determine active (lowest) priority group with quorum
		var active *int
		for p := 1; p <= 10; p++ {
			if counts[p] >= s.quorumSize {
				pp := p
				active = &pp
				break
			}
		}

		my := s.priority
		s.mu.Lock()
		s.activeGroup = active
		s.hasMyQuorum = counts[my] >= s.quorumSize
		s.mu.Unlock()
	}
}

//
// ==========================================
// FENCING LOGIC
// ==========================================
//

func runCommand(cmd string) {
	parts := strings.Fields(cmd)
	if len(parts) == 0 {
		return
	}
	done := make(chan struct{})
	go func() {
		_ = exec.Command(parts[0], parts[1:]...).Run()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
	}
}

func (s *State) fenceNow(reason string) {
	log.Errorf("FENCING triggered: %s", reason)
	s.metrics.FencingActive.Set(1)
	runCommand(s.fenceCmd)
	s.metrics.FencingActive.Set(0)
	now := time.Now()
	s.lastFence = &now
}

func (s *State) fenceLoop() {
	t := time.NewTicker(flagFenceTick)
	defer t.Stop()

	for range t.C {
		s.mu.Lock()
		active := s.activeGroup
		shouldFence := false

		// recompute current health flags
		if !s.brokerHealthy {
			shouldFence = true
		}
		if !s.hasMyQuorum {
			shouldFence = true
		}
		if active != nil && *active < s.priority {
			shouldFence = true // higher prio group active
		}

		now := time.Now()
		switch {
		case shouldFence && s.unhealthySince == nil:
			s.unhealthySince = &now
			log.Warn("Unhealthy condition detected — starting grace period")

		case shouldFence && s.unhealthySince != nil:
			if time.Since(*s.unhealthySince) >= s.grace {
				if s.lastFence == nil || time.Since(*s.lastFence) >= s.cooldown {
					reason := fmt.Sprintf("unhealthy sustained: brokerHealthy=%v, myQuorum=%v, activeGroup=%v",
						s.brokerHealthy, s.hasMyQuorum, active)
					s.mu.Unlock()
					s.fenceNow(reason)
					continue
				}
			}

		case !shouldFence:
			if s.unhealthySince != nil {
				log.Info("Node returned to healthy state")
			}
			s.unhealthySince = nil
		}
		s.mu.Unlock()
	}
}

//
// ==========================================
// HEARTBEAT LOOP
// ==========================================
//

func sendHeartbeat(node string, conn *net.UDPConn, target *net.UDPAddr, st *State) {
	healthy := st.checkBrokerHealth()
	st.mu.Lock()
	st.brokerHealthy = healthy
	st.mu.Unlock()

	if healthy {
		st.metrics.BrokerHealthy.Set(1)
	} else {
		st.metrics.BrokerHealthy.Set(0)
	}

	hb := HeartbeatData{Priority: st.priority, Healthy: healthy}
	msg := Message{Type: "heartbeat", Node: node, TS: time.Now().Unix(), Data: hb}
	sendMessage(conn, target, &msg)
	st.updatePeer(node, hb, msg.TS)
}

//
// ==========================================
// HTTP ENDPOINTS
// ==========================================
//

func rootHandler(st *State) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		healthy := st.brokerHealthy && st.hasMyQuorum &&
			(st.activeGroup == nil || *st.activeGroup == st.priority)
		st.mu.Unlock()

		if !healthy {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "unhealthy\n")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	}
}

func startHTTP(st *State, port int) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/", rootHandler(st))
	go func() {
		addr := fmt.Sprintf(":%d", port)
		log.Infof("HTTP server listening on %s", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()
}

//
// ==========================================
// UDP SETUP + MAIN
// ==========================================
//

type udpEndpoints struct {
	readConn *net.UDPConn
	sendAddr *net.UDPAddr
}

func setupUDP(multicast string, port int) (*udpEndpoints, error) {
	if multicast != "" {
		group, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", multicast, port))
		if err != nil {
			return nil, err
		}
		conn, err := net.ListenMulticastUDP("udp", nil, group)
		if err != nil {
			return nil, err
		}
		_ = conn.SetReadBuffer(1 << 20)
		return &udpEndpoints{readConn: conn, sendAddr: group}, nil
	}
	bind, _ := net.ResolveUDPAddr("udp", fmt.Sprintf("0.0.0.0:%d", port))
	conn, err := net.ListenUDP("udp", bind)
	if err != nil {
		return nil, err
	}
	sendAddr, _ := net.ResolveUDPAddr("udp", fmt.Sprintf("255.255.255.255:%d", port))
	return &udpEndpoints{readConn: conn, sendAddr: sendAddr}, nil
}

func main() {
	flag.Parse()
	if flagPriority < 1 {
		fmt.Fprintln(os.Stderr, "Error: --priority must be >= 1")
		os.Exit(1)
	}

	if flagDebug {
		log.SetLevel(log.DebugLevel)
	} else {
		log.SetLevel(log.InfoLevel)
	}
	log.SetFormatter(&log.TextFormatter{FullTimestamp: true})

	metrics := newMetrics()
	state := newState(flagPriority, flagQuorumSize, flagTimeout, flagGrace, flagCooldown, flagHealthURL, metrics)

	hostname, _ := os.Hostname()
	node := fmt.Sprintf("%s-prio%d", hostname, flagPriority)

	udp, err := setupUDP(flagMulticast, flagPort)
	if err != nil {
		log.Fatalf("UDP setup failed: %v", err)
	}
	defer udp.readConn.Close()

	go listenHeartbeats(udp.readConn, state)
	go state.quorumLoop()
	go state.fenceLoop()
	startHTTP(state, flagHTTPPort)

	go func() {
		t := time.NewTicker(flagHeartbeat)
		defer t.Stop()
		for range t.C {
			sendHeartbeat(node, udp.readConn, udp.sendAddr, state)
		}
	}()

	select {}
}

// utility (unused)
func readAll(r io.Reader) []byte {
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	return buf.Bytes()
}
