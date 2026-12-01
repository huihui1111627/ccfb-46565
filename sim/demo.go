package sim

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Demo 是网页用的活体演示:后台持续做扩缩容/滚动更新并注入客户端流量,
// 与自测共用同一套 Sim 规则生成与数据通路代码。
type Demo struct {
	mu      sync.Mutex
	sim     *Sim
	rng     *rand.Rand
	paused  bool
	step    int
	tick    int
	svcIDs  []string
	clients []string
	portSeq int
}

// NewDemo 构造一个演示用拓扑(固定种子,结果可复现)。
func NewDemo(seed int64) *Demo {
	nodes := buildNodes(6)
	s := New(seed, nodes)
	d := &Demo{sim: s, rng: rand.New(rand.NewSource(seed))}
	d.build()
	return d
}

func (d *Demo) build() {
	s := d.sim
	r := d.rng
	// 6 个有代表性的服务,覆盖各种能力组合。
	specs := []struct {
		name              string
		proto             Protocol
		v4, v6, localOnly bool
		restricted        bool
	}{
		{"科目一约考", TCP, true, true, false, false},
		{"科目二练车", TCP, true, false, true, false},
		{"科目三路考", UDP, true, true, false, false},
		{"考场调度(仅中心节点)", TCP, true, false, false, true},
		{"支付回调", TCP, true, true, true, false},
		{"短信网关", UDP, true, false, false, false},
	}
	for i, sp := range specs {
		svc := s.CreateService(sp.name, 2000+i, 30000+i, sp.proto, sp.v4, sp.v6, sp.localOnly)
		d.svcIDs = append(d.svcIDs, svc.ID)
		if sp.restricted {
			s.SetServiceNodes(svc.ID, []string{"node-1", "node-2"})
		}
		// 初始 2~4 个实例。
		n := 2 + r.Intn(3)
		for j := 0; j < n; j++ {
			node := s.NodeIDs()[r.Intn(6)]
			fams := []Family{V4}
			if sp.v6 && r.Intn(2) == 0 {
				fams = []Family{V4, V6}
			}
			if sp.v6 && r.Intn(7) == 0 {
				fams = []Family{V6}
			}
			s.AddEndpoint(svc.ID, node, fams...)
		}
		// 部分服务带外部地址。
		if i%2 == 0 {
			ext := fmt.Sprintf("198.18.0.%d", i+1)
			s.AddExternalIP(svc.ID, ext)
		}
	}
	for i := 0; i < 120; i++ {
		d.clients = append(d.clients, fmt.Sprintf("192.0.2.%d", i))
	}
}

// Snapshot 透传模拟器快照。
func (d *Demo) Snapshot(ctLimit int) Snapshot { return d.sim.Snapshot(ctLimit) }

// Sim 暴露内部模拟器(自测/手动操作复用)。
func (d *Demo) Sim() *Sim { return d.sim }

// Paused / SetPaused 控制后台循环。
func (d *Demo) Paused() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.paused
}

func (d *Demo) SetPaused(p bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.paused = p
}

// Step 手动推进一步(暂停时网页按钮调用)。
func (d *Demo) Step() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tickOnce()
}

func (d *Demo) nextPort() int {
	d.portSeq++
	return 40000 + d.portSeq
}

// Run 阻塞运行后台循环,每 interval 推进一步。
func (d *Demo) Run(interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			d.mu.Lock()
			if !d.paused {
				d.tickOnce()
			}
			d.mu.Unlock()
		}
	}
}

// tickOnce 一步:一次拓扑变更 + 一批客户端流量。
func (d *Demo) tickOnce() {
	d.tick++
	s := d.sim
	r := d.rng
	svcID := d.svcIDs[r.Intn(len(d.svcIDs))]
	svc, _ := s.Service(svcID)
	d.step++

	switch r.Intn(8) {
	case 0, 1, 2: // 扩容
		node := s.NodeIDs()[r.Intn(6)]
		fams := []Family{V4}
		if svc.VIP6 != "" {
			switch r.Intn(5) {
			case 0:
				fams = []Family{V6}
			case 1, 2:
				fams = []Family{V4, V6}
			}
		}
		s.AddEndpoint(svcID, node, fams...)
	case 3, 4: // 缩容
		if len(svc.Endpoints) > 0 {
			ids := sortedSet(svc.Endpoints)
			s.RemoveEndpoint(ids[r.Intn(len(ids))])
		}
	case 5: // 滚动更新
		if len(svc.Endpoints) > 0 {
			ids := sortedSet(svc.Endpoints)
			oldID := ids[r.Intn(len(ids))]
			ep, ok := s.Endpoint(oldID)
			if ok {
				node := ep.NodeID
				s.RemoveEndpoint(oldID)
				s.AddEndpoint(svcID, node, ep.Families...)
			}
		}
	case 6: // 外部地址增减
		exts := sortedSet(svc.External)
		if len(exts) > 0 && r.Intn(2) == 0 {
			s.RemoveExternalIP(svcID, exts[r.Intn(len(exts))])
		} else {
			ip := fmt.Sprintf("198.18.%d.%d", (d.tick>>8)&0xff+10, d.tick&0xff+1)
			s.AddExternalIP(svcID, ip)
		}
	default: // 节点开放范围切换
		if len(svc.EnabledNodes) > 0 {
			s.SetServiceNodes(svcID, nil)
		} else {
			n := 1 + r.Intn(3)
			all := s.NodeIDs()
			chosen := map[string]bool{}
			for len(chosen) < n {
				chosen[all[r.Intn(len(all))]] = true
			}
			s.SetServiceNodes(svcID, sortedSet(chosen))
		}
	}

	// 注入一批客户端流量(长短连接混合)。
	for i := 0; i < 24; i++ {
		d.inject(svcID)
	}
}

// inject 发一个模拟报文;TCP 部分连接保留以观察连接跟踪,其余关闭。
func (d *Demo) inject(fixedSvc string) {
	s := d.sim
	r := d.rng
	svcID := fixedSvc
	if r.Intn(2) == 0 {
		svcID = d.svcIDs[r.Intn(len(d.svcIDs))]
	}
	svc, ok := s.Service(svcID)
	if !ok {
		return
	}
	node := s.NodeIDs()[r.Intn(6)]
	var dstIP string
	var dstPort int
	nodeport := r.Intn(2) == 0
	if nodeport {
		v4, v6 := s.NodeIPs(node)
		dstIP, dstPort = v4, svc.NodePort
		if svc.VIP6 != "" && r.Intn(2) == 0 {
			dstIP = v6
		}
	} else {
		exts := sortedSet(svc.External)
		if len(exts) > 0 && r.Intn(2) == 0 {
			dstIP = exts[r.Intn(len(exts))]
		} else if svc.VIP6 != "" && r.Intn(2) == 0 {
			dstIP = svc.VIP6
		} else if svc.VIP4 != "" {
			dstIP = svc.VIP4
		} else {
			dstIP = svc.VIP6
		}
		dstPort = svc.Port
	}
	pkt := Packet{
		NodeID: node, SrcIP: d.clients[r.Intn(len(d.clients))],
		SrcPort: d.nextPort(), DstIP: dstIP, DstPort: dstPort, Proto: svc.Proto,
	}
	res := s.Process(pkt)
	// 约三分之一 TCP 连接保留,模拟长连接;其余立即挥手。
	if res.Verdict == VForward && svc.Proto == TCP && r.Intn(3) != 0 {
		s.CloseConnection(node, res.CTKey)
	}
}
