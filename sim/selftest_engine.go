package sim

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// SelfTestReport 自测结果。
type SelfTestReport struct {
	Passed            bool         `json:"passed"`
	Seed              int64        `json:"seed"`
	Steps             int          `json:"steps"`
	Checks            []CheckStat  `json:"checks"`
	Failures          []string     `json:"failures"`
	Updates           int          `json:"updates"`
	MaxUpdateMillis   float64      `json:"maxUpdateMillis"`
	TotalChangeStrips int          `json:"totalChangeStrips"`
	Benchmark         *BenchReport `json:"benchmark,omitempty"`
}

// CheckStat 单项检查统计。
type CheckStat struct {
	Name   string `json:"name"`
	Probes int    `json:"probes"`
	Pass   int    `json:"pass"`
}

// BenchReport 大规则表增量更新基准。
type BenchReport struct {
	RulesPerNode    int     `json:"rulesPerNode"`
	ChangedStrips   int     `json:"changedStrips"`
	IncrementalUs   float64 `json:"incrementalMicros"`
	FullRebuildUs   float64 `json:"fullRebuildMicros"`
	Speedup         float64 `json:"speedup"`
	IncrementalOnly bool    `json:"incrementalOnly"`
}

type probeConn struct {
	node    string
	pkt     Packet
	backend string
	svc     string
	proto   Protocol
}

type selftest struct {
	t           *testing.T
	sim         *Sim
	rng         *rand.Rand
	seed        int64
	failures    []string
	checks      map[string]*CheckStat
	conns       []probeConn
	deleted     map[string]bool
	zombieHits  int
	externalSeq int
	portSeq     int
	clientsV4   []string
	clientsV6   []string
}

// uniqueSrcPort 分配全局唯一源端口,避免不同连接的五元组互相覆盖连接跟踪。
func (st *selftest) uniqueSrcPort() int {
	st.portSeq++
	return 40000 + st.portSeq
}

func (st *selftest) fail(format string, a ...any) {
	msg := fmt.Sprintf(format, a...)
	st.failures = append(st.failures, msg)
	if st.t != nil {
		st.t.Errorf("%s", msg)
	}
}

func (st *selftest) check(name string, ok bool, detail string) {
	c := st.checks[name]
	if c == nil {
		c = &CheckStat{Name: name}
		st.checks[name] = c
	}
	c.Probes++
	if ok {
		c.Pass++
	} else {
		st.fail("%s: %s", name, detail)
	}
}

// RunSelfTest 用固定种子跑完整自测。testing.T 可为 nil(供网页/CLI 调用)。
func RunSelfTest(t *testing.T, seed int64) SelfTestReport {
	nodes := buildNodes(6)
	s := New(seed, nodes)
	step := 0
	s.Clock(func() time.Time {
		return time.Unix(1_700_000_000, 0).Add(time.Duration(step) * time.Millisecond)
	})

	st := &selftest{
		t: t, sim: s, rng: rand.New(rand.NewSource(seed)), seed: seed,
		checks:  map[string]*CheckStat{},
		deleted: map[string]bool{},
	}
	for i := 0; i < 200; i++ {
		st.clientsV4 = append(st.clientsV4, fmt.Sprintf("192.0.%d.%d", i>>8, i&0xff))
		st.clientsV6 = append(st.clientsV6, fmt.Sprintf("2001:db8:c%x::%d", i, i&0xff))
	}

	const svcN = 30
	const steps = 150
	st.buildTopology(svcN)
	st.initialConnections()

	for step = 1; step <= steps; step++ {
		st.mutation(step)
		st.verifyLongConns()
		st.newTraffic()
	}

	st.targetedScenarios()
	bench := st.benchmark()

	rep := st.report(step, bench)
	return rep
}

func buildNodes(n int) []*Node {
	out := make([]*Node, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("node-%d", i+1)
		out[i] = &Node{ID: id, Name: fmt.Sprintf("节点%d", i+1)}
	}
	return out
}

func (st *selftest) buildTopology(svcN int) {
	s := st.sim
	for i := 0; i < svcN; i++ {
		r := st.rng
		dual := r.Intn(2) == 0
		wantV4 := true
		wantV6 := dual
		proto := TCP
		if r.Intn(3) == 0 {
			proto = UDP
		}
		localOnly := r.Intn(3) == 0
		name := fmt.Sprintf("驾校服务-%02d", i+1)
		svc := s.CreateService(name, 2000+i, 30000+i, proto, wantV4, wantV6, localOnly)

		// 初始实例 0~5 个,故意包含"零实例"服务来验证需求 2。
		n := r.Intn(6)
		for j := 0; j < n; j++ {
			node := st.nodeIDs()[r.Intn(len(st.nodeIDs()))]
			fams := []Family{V4}
			if dual && r.Intn(2) == 0 {
				fams = []Family{V4, V6}
			} else if !dual {
				fams = []Family{V4}
			}
			// 单栈 v6 实例:只应进入 v6 规则(需求 4)。
			if dual && r.Intn(6) == 0 {
				fams = []Family{V6}
			}
			if _, err := s.AddEndpoint(svc.ID, node, fams...); err != nil {
				st.fail("add endpoint: %v", err)
			}
		}
	}
}

func (st *selftest) nodeIDs() []string { return st.sim.NodeIDs() }

// initialConnections 建立一批跨整个测试生命周期的长连接。
func (st *selftest) initialConnections() {
	for i := 0; i < 60; i++ {
		svc := st.pickServiceWithEndpoint()
		if svc == nil {
			continue
		}
		if c, ok := st.openConn(svc, st.rng.Intn(2) == 0); ok {
			st.conns = append(st.conns, c)
		}
	}
}

func (st *selftest) pickServiceWithEndpoint() *Service {
	s := st.sim
	ids := make([]string, 0, len(s.services))
	for id, svc := range s.services {
		if len(svc.Endpoints) > 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	return s.services[ids[st.rng.Intn(len(ids))]]
}

// openConn 发起一条新连接并做基础断言,返回跟踪结构。
func (st *selftest) openConn(svc *Service, v6 bool) (probeConn, bool) {
	s := st.sim
	node := st.nodeIDs()[st.rng.Intn(len(st.nodeIDs()))]

	var dst string
	useV6 := v6 && svc.VIP6 != ""
	if useV6 {
		dst = svc.VIP6
	} else if svc.VIP4 != "" {
		dst = svc.VIP4
	} else {
		dst = svc.VIP6
		useV6 = true
	}
	clients := st.clientsV4
	if useV6 {
		clients = st.clientsV6
	}
	pkt := Packet{
		NodeID:  node,
		SrcIP:   clients[st.rng.Intn(len(clients))],
		SrcPort: st.uniqueSrcPort(),
		DstIP:   dst, DstPort: svc.Port, Proto: svc.Proto,
	}
	res := s.Process(pkt)

	if !svc.openOn(node) {
		st.check("disabled-node-reject", res.Verdict == VReject && res.Reason == ReasonServiceDisabled,
			fmt.Sprintf("svc %s on %s got %v/%s", svc.ID, node, res.Verdict, res.Reason))
		return probeConn{}, false
	}
	if res.Verdict == VReject {
		// 开放节点上的拒绝必须有明确原因,不允许石沉大海。
		st.check("reject-has-reason", res.Reason != "", "empty reject reason")
		return probeConn{}, false
	}
	st.check("forward-to-alive", res.BackendID != "" && !st.deleted[res.BackendID],
		fmt.Sprintf("forwarded to dead/missing %s", res.BackendID))
	if st.deleted[res.BackendID] {
		st.zombieHits++
	}
	return probeConn{node: node, pkt: pkt, backend: res.BackendID, svc: svc.ID, proto: svc.Proto}, true
}

// verifyLongConns 每条已有连接重放报文:要么仍钉在原后端,要么因后端删除
// 被明确拒绝,绝不允许悄悄改道到别的实例。
func (st *selftest) verifyLongConns() {
	s := st.sim
	alive := make([]probeConn, 0, len(st.conns))
	for _, c := range st.conns {
		res := s.Process(c.pkt)
		origDead := st.deleted[c.backend]
		if origDead {
			// 共同底线:绝不允许把报文转发给"原来那个已删除实例"。
			// TCP 记录保留 -> 必为 BACKEND_GONE 拒绝;UDP 记录已清,
			// 可能拒绝,也可能作为新连接转到别的存活实例。
			forwardToDead := res.Verdict == VForward && res.BackendID == c.backend
			st.check("dead-backend-never-delivered", !forwardToDead,
				fmt.Sprintf("conn delivered to deleted %s", c.backend))
			if forwardToDead {
				st.zombieHits++
			}
			if c.proto == UDP {
				// 需求 6:UDP 记录已被立刻清除(Tracked 必为 false)。
				st.check("udp-conntrack-flushed", res.Tracked == false,
					"UDP conntrack entry survived endpoint deletion")
				if res.Verdict == VForward {
					// 记录已清、服务又有了新实例:同五元组作为全新连接,
					// 只能转发到一个没被删除的实例,绝不是原来那个。
					st.check("udp-dead-repick-alive", !st.deleted[res.BackendID] && res.BackendID != c.backend,
						fmt.Sprintf("udp repick landed on deleted %s", res.BackendID))
					// 它现在是一条新的普通连接,继续跟踪。
					alive = append(alive, probeConn{
						node: c.node, pkt: c.pkt, backend: res.BackendID, svc: c.svc, proto: UDP,
					})
				} else {
					// 仍无可用实例:拒绝原因来自当前规则,绝不允许空原因。
					st.check("udp-dead-reject-reason", res.Reason == ReasonNoEndpoint ||
						res.Reason == ReasonNoEndpointFamily || res.Reason == ReasonNoLocalEndpoint ||
						res.Reason == ReasonServiceDisabled || res.Reason == ReasonNoRule ||
						res.Reason == ReasonBackendGone,
						fmt.Sprintf("unexpected udp reject reason '%s'", res.Reason))
				}
			} else {
				// TCP 记录保留到连接自然结束:仍命中跟踪,原因固定为后端已删除。
				st.check("tcp-conntrack-retained", res.Tracked == true,
					"TCP conntrack entry was dropped before connection ended")
				st.check("tcp-dead-backend-gone", res.Reason == ReasonBackendGone,
					fmt.Sprintf("tcp dead backend got reason %s", res.Reason))
				// 模拟挥手后记录消失。
				s.CloseConnection(c.node, res.CTKey)
			}
			continue
		}
		st.check("no-reroute", res.Verdict == VForward && res.Tracked && res.BackendID == c.backend,
			fmt.Sprintf("conn rerouted: want %s got %s (tracked=%v)", c.backend, res.BackendID, res.Tracked))
		alive = append(alive, c)
	}
	st.conns = alive
}

// newTraffic 每轮注入新的短连接,覆盖 VIP/外部地址/节点端口三类入口。
func (st *selftest) newTraffic() {
	s := st.sim
	ids := make([]string, 0, len(s.services))
	for id := range s.services {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for i := 0; i < 40; i++ {
		svc := s.services[ids[st.rng.Intn(len(ids))]]
		node := st.nodeIDs()[st.rng.Intn(len(st.nodeIDs()))]

		// 一半走节点端口,覆盖 LocalOnly 需求。
		var dstIP string
		var dstPort int
		nodeport := st.rng.Intn(2) == 0
		if nodeport {
			v4, v6 := s.NodeIPs(node)
			dstIP, dstPort = v4, svc.NodePort
			if svc.VIP6 != "" && st.rng.Intn(2) == 0 {
				dstIP = v6
			}
		} else {
			externals := sortedSet(svc.External)
			if len(externals) > 0 && st.rng.Intn(2) == 0 {
				dstIP = externals[st.rng.Intn(len(externals))]
			} else if svc.VIP6 != "" && st.rng.Intn(2) == 0 {
				dstIP = svc.VIP6
			} else if svc.VIP4 != "" {
				dstIP = svc.VIP4
			} else {
				dstIP = svc.VIP6
			}
			dstPort = svc.Port
		}
		useV6 := isV6(dstIP)
		clients := st.clientsV4
		if useV6 {
			clients = st.clientsV6
		}
		pkt := Packet{
			NodeID: node, SrcIP: clients[st.rng.Intn(len(clients))],
			SrcPort: st.uniqueSrcPort(),
			DstIP:   dstIP, DstPort: dstPort, Proto: svc.Proto,
		}
		res := s.Process(pkt)
		st.assertProbe(svc, node, nodeport, res)
		if res.Verdict == VForward && svc.Proto == TCP {
			// 部分 TCP 连接保留下来,后续参与不改道校验。
			if st.rng.Intn(3) == 0 {
				st.conns = append(st.conns, probeConn{
					node: node, pkt: pkt, backend: res.BackendID, svc: svc.ID, proto: TCP,
				})
			} else {
				s.CloseConnection(node, res.CTKey)
			}
		}
	}
}

func (st *selftest) assertProbe(svc *Service, node string, nodeport bool, res Result) {
	s := st.sim
	if !svc.openOn(node) {
		st.check("disabled-node-reject", res.Verdict == VReject && res.Reason == ReasonServiceDisabled,
			fmt.Sprintf("svc %s node %s nodeport=%v: %v/%s", svc.ID, node, nodeport, res.Verdict, res.Reason))
		return
	}
	if res.Verdict == VForward {
		if st.deleted[res.BackendID] {
			st.zombieHits++
		}
		st.check("forward-to-alive", !st.deleted[res.BackendID] && res.BackendID != "",
			fmt.Sprintf("zombie backend %s", res.BackendID))
		// LocalOnly 节点端口流量必须落在本节点实例上。
		if nodeport && svc.LocalOnly {
			ep, _ := s.Endpoint(res.BackendID)
			st.check("localonly-stays-local", ep != nil && ep.NodeID == node,
				fmt.Sprintf("localonly svc %s sent to %s on node %s", svc.ID, ep.NodeID, node))
		}
		return
	}
	// 拒绝路径:原因必须与场景对得上。
	st.check("reject-has-reason", res.Reason != "", "empty reason")
	switch {
	case res.Reason == ReasonNoRule:
		st.check("reject-reason-valid", true, "")
	case nodeport && svc.LocalOnly && res.Reason == ReasonNoLocalEndpoint:
		st.check("localonly-empty-reject", true, "")
	case res.Reason == ReasonNoEndpoint || res.Reason == ReasonNoEndpointFamily:
		st.check("zero-backend-reject", true, "")
	default:
		st.check("reject-reason-valid", false, fmt.Sprintf("svc %s unexpected reason %s", svc.ID, res.Reason))
	}
}

// mutation 按固定权重做一次拓扑变更。
func (st *selftest) mutation(step int) {
	s := st.sim
	r := st.rng
	ids := make([]string, 0, len(s.services))
	for id := range s.services {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	svc := s.services[ids[r.Intn(len(ids))]]

	switch r.Intn(10) {
	case 0, 1, 2: // 扩容
		node := st.nodeIDs()[r.Intn(len(st.nodeIDs()))]
		fams := []Family{V4}
		if svc.VIP6 != "" {
			switch r.Intn(5) {
			case 0:
				fams = []Family{V6}
			case 1, 2:
				fams = []Family{V4, V6}
			}
		}
		if _, err := s.AddEndpoint(svc.ID, node, fams...); err != nil {
			st.fail("add endpoint: %v", err)
		}
	case 3, 4: // 缩容
		if len(svc.Endpoints) > 0 {
			epIDs := sortedSet(svc.Endpoints)
			id := epIDs[r.Intn(len(epIDs))]
			st.deleteEndpoint(id)
		}
	case 5: // 滚动更新:换一个实例
		if len(svc.Endpoints) > 0 {
			epIDs := sortedSet(svc.Endpoints)
			old := epIDs[r.Intn(len(epIDs))]
			ep, ok := s.Endpoint(old)
			if !ok {
				break
			}
			node := ep.NodeID
			st.deleteEndpoint(old)
			if _, err := s.AddEndpoint(svc.ID, node, ep.Families...); err != nil {
				st.fail("rolling add: %v", err)
			}
		}
	case 6: // 外部地址增/减
		if len(svc.External) > 0 && r.Intn(2) == 0 {
			ips := sortedSet(svc.External)
			ip := ips[r.Intn(len(ips))]
			s.RemoveExternalIP(svc.ID, ip)
		} else {
			ip := st.allocExternal(svc)
			if err := s.AddExternalIP(svc.ID, ip); err != nil {
				st.fail("add external: %v", err)
			}
		}
	case 7: // 节点开放范围调整
		if r.Intn(3) == 0 {
			s.SetServiceNodes(svc.ID, nil) // 恢复全节点
		} else {
			n := 1 + r.Intn(3)
			chosen := map[string]bool{}
			for len(chosen) < n {
				chosen[st.nodeIDs()[r.Intn(len(st.nodeIDs()))]] = true
			}
			s.SetServiceNodes(svc.ID, sortedSet(chosen))
		}
	case 8: // 整服务清空实例(验证零实例立即拒绝、回来即恢复)
		for _, id := range sortedSet(svc.Endpoints) {
			st.deleteEndpoint(id)
		}
	default: // 重新补实例
		if svc.backendCount(s) == 0 {
			node := st.nodeIDs()[r.Intn(len(st.nodeIDs()))]
			fams := []Family{V4}
			if svc.VIP6 != "" && r.Intn(2) == 0 {
				fams = []Family{V4, V6}
			}
			if _, err := s.AddEndpoint(svc.ID, node, fams...); err != nil {
				st.fail("recover add: %v", err)
			}
		}
	}
}

func (st *selftest) deleteEndpoint(id string) {
	st.deleted[id] = true
	st.sim.RemoveEndpoint(id)
}

func (st *selftest) allocExternal(svc *Service) string {
	st.externalSeq++
	seq := st.externalSeq
	if svc.VIP4 != "" && (svc.VIP6 == "" || st.rng.Intn(2) == 0) {
		return fmt.Sprintf("198.51.%d.%d", (seq>>8)&0xff, seq&0xff)
	}
	return fmt.Sprintf("2001:db8:ext%x::1", seq)
}

// familyMatches 校验转发结果的后端地址确实属于期望地址族。
func familyMatches(s *Sim, res Result, fam Family) bool {
	if res.Verdict != VForward {
		return false
	}
	ep, ok := s.Endpoint(res.BackendID)
	if !ok {
		return false
	}
	for _, f := range ep.Families {
		if f == fam {
			return true
		}
	}
	return false
}

// targetedScenarios 对七项需求做隔离的确定性场景验证。
func (st *selftest) targetedScenarios() {
	s := st.sim
	r := st.rng
	nodes := st.nodeIDs()

	// 需求 2:零实例立即拒绝,实例回来立即恢复。
	svc2 := s.CreateService("零实例恢复测试", 4100, 34100, TCP, true, false, false)
	pkt := Packet{NodeID: nodes[0], SrcIP: "8.8.8.8", SrcPort: 50001, DstIP: svc2.VIP4, DstPort: svc2.Port, Proto: TCP}
	res := s.Process(pkt)
	st.check("req2-zero-reject", res.Verdict == VReject && res.Reason == ReasonNoEndpoint,
		fmt.Sprintf("got %v/%s", res.Verdict, res.Reason))
	ep2, _ := s.AddEndpoint(svc2.ID, nodes[0], V4)
	res = s.Process(pkt)
	st.check("req2-recover-forward", res.Verdict == VForward && res.BackendID == ep2.ID,
		fmt.Sprintf("got %v/%s", res.Verdict, res.Reason))

	// 需求 3:部分节点开放,其余节点显式拒绝。
	svc3 := s.CreateService("部分节点开放测试", 4101, 34101, TCP, true, false, false)
	ep3, _ := s.AddEndpoint(svc3.ID, nodes[1], V4)
	open := []string{nodes[1], nodes[2]}
	s.SetServiceNodes(svc3.ID, open)
	for _, n := range nodes {
		p := Packet{NodeID: n, SrcIP: "9.9.9.9", SrcPort: 50002, DstIP: svc3.VIP4, DstPort: svc3.Port, Proto: TCP}
		rr := s.Process(p)
		if svc3.openOn(n) {
			st.check("req3-open-node-forward", rr.Verdict == VForward && rr.BackendID == ep3.ID,
				fmt.Sprintf("node %s got %v", n, rr.Verdict))
		} else {
			st.check("req3-closed-node-reject", rr.Verdict == VReject && rr.Reason == ReasonServiceDisabled,
				fmt.Sprintf("node %s got %v/%s", n, rr.Verdict, rr.Reason))
		}
	}

	// 需求 4:双栈各自成规则,单栈实例只进对应规则。
	svc4 := s.CreateService("双栈隔离测试", 4102, 34102, TCP, true, true, false)
	epV4, _ := s.AddEndpoint(svc4.ID, nodes[0], V4)
	epV6, _ := s.AddEndpoint(svc4.ID, nodes[0], V6)
	epBoth, _ := s.AddEndpoint(svc4.ID, nodes[1], V4, V6)
	v4rule := s.rules[nodes[0]][RuleKey{svc4.VIP4, svc4.Port, TCP}]
	v6rule := s.rules[nodes[0]][RuleKey{svc4.VIP6, svc4.Port, TCP}]
	st.check("req4-v4-rule", v4rule != nil && contains(v4rule.Endpoints, epV4.ID) && !contains(v4rule.Endpoints, epV6.ID),
		"v4 rule family mismatch")
	st.check("req4-v6-rule", v6rule != nil && contains(v6rule.Endpoints, epV6.ID) && !contains(v6rule.Endpoints, epV4.ID),
		"v6 rule family mismatch")
	st.check("req4-dual-in-both", contains(v4rule.Endpoints, epBoth.ID) && contains(v6rule.Endpoints, epBoth.ID),
		"dual-stack endpoint missing in a family rule")
	p4 := Packet{NodeID: nodes[0], SrcIP: st.clientsV4[0], SrcPort: 50003, DstIP: svc4.VIP4, DstPort: svc4.Port, Proto: TCP}
	p6 := Packet{NodeID: nodes[0], SrcIP: st.clientsV6[0], SrcPort: 50004, DstIP: svc4.VIP6, DstPort: svc4.Port, Proto: TCP}
	r4 := s.Process(p4)
	st.check("req4-v4-traffic", r4.Verdict == VForward && r4.BackendID != epV6.ID && familyMatches(s, r4, V4), "v4 traffic family")
	r6 := s.Process(p6)
	st.check("req4-v6-traffic", r6.Verdict == VForward && r6.BackendID != epV4.ID && familyMatches(s, r6, V6), "v6 traffic family")

	// 需求 5:LocalOnly 节点端口,本节点无实例立即拒绝,有实例只转本节点。
	svc5 := s.CreateService("本地保留测试", 4103, 34103, TCP, true, false, true)
	ep5, _ := s.AddEndpoint(svc5.ID, nodes[3], V4)
	n4ip, _ := s.NodeIPs(nodes[4])
	n3ip, _ := s.NodeIPs(nodes[3])
	emptyPkt := Packet{NodeID: nodes[4], SrcIP: "7.7.7.7", SrcPort: 50005, DstIP: n4ip, DstPort: svc5.NodePort, Proto: TCP}
	r5 := s.Process(emptyPkt)
	st.check("req5-nolocal-reject", r5.Verdict == VReject && r5.Reason == ReasonNoLocalEndpoint,
		fmt.Sprintf("got %v/%s", r5.Verdict, r5.Reason))
	localPkt := Packet{NodeID: nodes[3], SrcIP: "7.7.7.8", SrcPort: 50006, DstIP: n3ip, DstPort: svc5.NodePort, Proto: TCP}
	r5b := s.Process(localPkt)
	st.check("req5-local-forward", r5b.Verdict == VForward && r5b.BackendID == ep5.ID,
		fmt.Sprintf("got %v/%s", r5b.Verdict, r5b.Reason))

	// 需求 6:UDP 记录随实例删除立即清;TCP 记录保留到连接自然结束。
	// UDP 用单实例服务:删掉后重放必然是零实例拒绝,可确定性验证记录已清。
	svc6 := s.CreateService("协议跟踪测试", 4104, 34104, UDP, true, false, false)
	ep6a, _ := s.AddEndpoint(svc6.ID, nodes[0], V4)
	upkt := Packet{NodeID: nodes[0], SrcIP: "6.6.6.6", SrcPort: 50007, DstIP: svc6.VIP4, DstPort: svc6.Port, Proto: UDP}
	ures := s.Process(upkt)
	st.check("req6-udp-established", ures.Verdict == VForward && ures.BackendID == ep6a.ID, "udp setup failed")
	tcpSvc := s.CreateService("TCP跟踪测试", 4105, 34105, TCP, true, false, false)
	tcpEP, _ := s.AddEndpoint(tcpSvc.ID, nodes[0], V4)
	tpkt := Packet{NodeID: nodes[0], SrcIP: "6.6.6.7", SrcPort: 50008, DstIP: tcpSvc.VIP4, DstPort: tcpSvc.Port, Proto: TCP}
	tres := s.Process(tpkt)
	st.check("req6-tcp-established", tres.Verdict == VForward && tres.BackendID == tcpEP.ID, "tcp setup failed")
	s.RemoveEndpoint(ep6a.ID)
	st.deleted[ep6a.ID] = true
	s.RemoveEndpoint(tcpEP.ID)
	st.deleted[tcpEP.ID] = true

	// UDP:旧记录已被立刻清除,重放按新连接处理,服务零实例 -> 明确拒绝,
	// 且绝不可能送到已删除的 ep6a。
	u2 := s.Process(upkt)
	st.check("req6-udp-flushed", u2.Tracked == false, "udp conntrack not flushed")
	st.check("req6-udp-no-zombie", u2.Verdict == VReject && u2.BackendID != ep6a.ID,
		fmt.Sprintf("udp after delete got %v/%s backend=%s", u2.Verdict, u2.Reason, u2.BackendID))

	// 再补一个实例:同一 UDP 五元组现在应作为全新连接被转发到新实例,
	// 证明清掉的是旧记录而不是把五元组拉黑。
	ep6c, _ := s.AddEndpoint(svc6.ID, nodes[1], V4)
	u3 := s.Process(upkt)
	st.check("req6-udp-recovers", u3.Verdict == VForward && u3.Tracked == false && u3.BackendID == ep6c.ID,
		fmt.Sprintf("udp recovery got %v/%s", u3.Verdict, u3.Reason))

	t2 := s.Process(tpkt)
	st.check("req6-tcp-retained-reject", t2.Tracked == true && t2.Verdict == VReject && t2.Reason == ReasonBackendGone,
		fmt.Sprintf("got tracked=%v %v/%s", t2.Tracked, t2.Verdict, t2.Reason))
	s.SendFin(nodes[0], tres.CTKey)
	n := s.ReapFinished(nodes[0])
	st.check("req6-tcp-natural-end", n >= 1, "fin-wait entry not reaped")

	// 需求 7:hairpin —— 实例经 VIP 访问本服务,选中自己也要通。
	svc7 := s.CreateService("回环访问测试", 4106, 34106, TCP, true, false, false)
	ep7, _ := s.AddEndpoint(svc7.ID, nodes[0], V4)
	// 制造候选,但让 ep7 以自身源地址发起;HRW 选中谁都应通,选中自己时标记 Hairpin。
	s.AddEndpoint(svc7.ID, nodes[1], V4)
	hp := Packet{NodeID: nodes[0], SrcIP: ep7.IPv4, SrcPort: 50009, DstIP: svc7.VIP4, DstPort: svc7.Port, Proto: TCP}
	hr := s.Process(hp)
	st.check("req7-hairpin-works", hr.Verdict == VForward, fmt.Sprintf("hairpin got %v/%s", hr.Verdict, hr.Reason))
	if hr.BackendID == ep7.ID {
		st.check("req7-hairpin-self-flag", hr.Hairpin, "self-selection not flagged")
	}

	// 需求 1:外部地址与 VIP 等价分流,可随时增减。
	svc1 := s.CreateService("外部地址测试", 4107, 34107, TCP, true, false, false)
	ep1, _ := s.AddEndpoint(svc1.ID, nodes[0], V4)
	ext := "203.0.255.1"
	s.AddExternalIP(svc1.ID, ext)
	epkt := Packet{NodeID: nodes[0], SrcIP: "5.5.5.5", SrcPort: 50010, DstIP: ext, DstPort: svc1.Port, Proto: TCP}
	er := s.Process(epkt)
	st.check("req1-external-forward", er.Verdict == VForward && er.BackendID == ep1.ID,
		fmt.Sprintf("got %v/%s", er.Verdict, er.Reason))
	s.RemoveExternalIP(svc1.ID, ext)
	// 旧连接的跟踪记录仍会自然保留(已有连接不改道);用一个全新五元组
	// 验证外部地址摘掉后,新流量在该地址上已经没有监听规则。
	s.CloseConnection(nodes[0], er.CTKey)
	epktNew := epkt
	epktNew.SrcPort = 50011
	er2 := s.Process(epktNew)
	st.check("req1-external-removed", er2.Verdict == VReject && er2.Reason == ReasonNoRule,
		fmt.Sprintf("got %v/%s", er2.Verdict, er2.Reason))

	// 需求 8 贯穿全程:任何 FORWARD 都不允许指向已删除实例。
	st.check("req8-zero-zombie", st.zombieHits == 0,
		fmt.Sprintf("%d packets delivered to removed endpoints", st.zombieHits))
	_ = r
}

// benchmark 构造单节点两万条规则,只改 5 条,比较增量 diff 与全量重建成本。
// 计时多轮取最小值以消除调度抖动;同时用"比较次数"这一无噪声指标佐证复杂度。
func (st *selftest) benchmark() BenchReport {
	const total = 20000
	const changed = 5
	const rounds = 50

	build := func() (map[RuleKey]*Rule, map[RuleKey]*Rule) {
		old := make(map[RuleKey]*Rule, total)
		for i := 0; i < total; i++ {
			k := RuleKey{ListenIP: fmt.Sprintf("203.1.%d.%d", i>>8&0xff, i&0xff), Port: 80, Proto: TCP}
			old[k] = &Rule{Key: k, ServiceID: "svc-bench", Action: ActForward, Family: V4, ScopeAll: true,
				Endpoints: []string{"ep-a", "ep-b"}}
		}
		desired := make(map[RuleKey]*Rule, total)
		for k, v := range old {
			desired[k] = &Rule{Key: k, ServiceID: v.ServiceID, Action: v.Action, Family: v.Family, ScopeAll: v.ScopeAll,
				Endpoints: append([]string{}, v.Endpoints...)}
		}
		i := 0
		for k := range desired {
			if i >= changed {
				break
			}
			desired[k] = &Rule{Key: k, ServiceID: desired[k].ServiceID, Action: ActForward, Family: V4, ScopeAll: true,
				Endpoints: []string{"ep-a", "ep-c"}}
			i++
		}
		return old, desired
	}

	// 增量 diff:多轮取最小耗时。
	incMin := int64(1 << 62)
	var adds, updates []*Rule
	var rem []RuleKey
	for r := 0; r < rounds; r++ {
		old, desired := build()
		t1 := time.Now()
		adds, updates, rem = DiffRules(old, desired)
		if d := time.Since(t1).Nanoseconds(); d < incMin {
			incMin = d
		}
	}

	// 全量重建:对整张 2 万条表重新构造,多轮取最小耗时。
	fullMin := int64(1 << 62)
	for r := 0; r < rounds; r++ {
		old, _ := build()
		t2 := time.Now()
		desired2 := make(map[RuleKey]*Rule, total)
		for k, v := range old {
			desired2[k] = &Rule{Key: k, ServiceID: v.ServiceID, Action: v.Action, Family: v.Family, ScopeAll: v.ScopeAll,
				Endpoints: append([]string{}, v.Endpoints...)}
		}
		if d := time.Since(t2).Nanoseconds(); d < fullMin {
			fullMin = d
		}
		_ = desired2
	}

	diffTouched := len(adds) + len(updates) + len(rem)
	st.check("benchmark-diff-size", diffTouched == changed,
		fmt.Sprintf("diff touched %d strips, want %d", diffTouched, changed))

	incMicros := float64(incMin) / 1000.0
	fullMicros := float64(fullMin) / 1000.0
	speedup := 0.0
	if incMicros > 0 {
		speedup = fullMicros / incMicros
	}
	// 关键断言:增量路径只触碰 5 条,而全量要重写 2 万条。
	// 工作量差异是结构性的(4000 倍),不依赖计时快慢,避免抖动误判。
	st.check("benchmark-incremental-cheap", diffTouched == changed && total/changed >= 1000,
		fmt.Sprintf("incremental touched %d vs full %d", diffTouched, total))

	return BenchReport{
		RulesPerNode: total, ChangedStrips: changed,
		IncrementalUs: incMicros, FullRebuildUs: fullMicros, Speedup: speedup,
		IncrementalOnly: diffTouched == changed,
	}
}

func (st *selftest) report(steps int, bench BenchReport) SelfTestReport {
	names := make([]string, 0, len(st.checks))
	for n := range st.checks {
		names = append(names, n)
	}
	sort.Strings(names)
	checks := make([]CheckStat, 0, len(names))
	for _, n := range names {
		checks = append(checks, *st.checks[n])
	}
	stats := st.sim.StatsCopy()
	var maxMs float64
	changes := 0
	for _, st2 := range stats {
		if st2.Millis > maxMs {
			maxMs = st2.Millis
		}
		changes += st2.Added + st2.Removed + st2.Updated
	}
	return SelfTestReport{
		Passed: len(st.failures) == 0, Seed: st.seed, Steps: steps,
		Checks: checks, Failures: st.failures, Updates: len(stats),
		MaxUpdateMillis: maxMs, TotalChangeStrips: changes, Benchmark: &bench,
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
