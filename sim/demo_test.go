package sim

import "testing"

// TestDemoDriver 验证网页背后的活体演示驱动器长期运行不产生僵尸报文、
// 规则表始终可解析,且各种拒绝原因都会在真实流量下出现。
func TestDemoDriver(t *testing.T) {
	d := NewDemo(20261202)
	s := d.Sim()

	reasons := map[string]int{}
	for i := 0; i < 300; i++ {
		d.Step()
	}
	snap := d.Snapshot(50)
	if len(snap.Nodes) != 6 || len(snap.Services) == 0 {
		t.Fatalf("demo topology wrong: nodes=%d services=%d", len(snap.Nodes), len(snap.Services))
	}
	// 收集规则表里出现过的全部拒绝原因。
	for _, n := range snap.Nodes {
		for _, r := range n.Rules {
			if r.Action == ActReject {
				reasons[r.Reason]++
			}
			// 转发规则的后端必须都还活着。
			for _, epID := range r.Endpoints {
				if _, ok := s.Endpoint(epID); !ok {
					t.Fatalf("rule references missing endpoint %s", epID)
				}
			}
		}
		// 连接跟踪指向的后端要么存活,要么是 TCP 保留记录(状态仍合法)。
		for _, c := range n.Conntrack {
			ep, ok := s.Endpoint(c.BackendID)
			if ok && ep.Alive {
				continue
			}
			if c.Proto != TCP {
				t.Fatalf("non-TCP conntrack entry points to dead backend %s", c.BackendID)
			}
		}
	}
	t.Logf("300 步后拒绝原因分布: %v", reasons)
	// 演示里 LocalOnly 服务和受限服务必然产生这两类拒绝。
	if reasons[ReasonServiceDisabled] == 0 {
		t.Errorf("expected SERVICE_DISABLED reject rules in demo")
	}
	if reasons[ReasonNoLocalEndpoint] == 0 {
		t.Errorf("expected NO_LOCAL_ENDPOINT reject rules in demo")
	}

	// 暂停/继续/单步控制可用。
	d.SetPaused(true)
	if !d.Paused() {
		t.Fatal("pause not effective")
	}
	before := len(s.StatsCopy())
	d.Step()
	if len(s.StatsCopy()) <= before {
		t.Fatal("manual step did not advance state")
	}
	d.SetPaused(false)
}

// TestZeroEndpointRejectInDemo 直接构造零实例服务,确认演示数据通路返回
// NO_ENDPOINT 而不是把报文丢掉。
func TestZeroEndpointRejectInDemo(t *testing.T) {
	d := NewDemo(99)
	s := d.Sim()
	svc := s.CreateService("临时零实例", 4500, 34500, TCP, true, false, false)
	node := s.NodeIDs()[0]
	pkt := Packet{NodeID: node, SrcIP: "203.0.113.9", SrcPort: 45001, DstIP: svc.VIP4, DstPort: svc.Port, Proto: TCP}
	res := s.Process(pkt)
	if res.Verdict != VReject || res.Reason != ReasonNoEndpoint {
		t.Fatalf("zero endpoint want NO_ENDPOINT reject, got %v/%s", res.Verdict, res.Reason)
	}
}
