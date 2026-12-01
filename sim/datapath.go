package sim

import (
	"fmt"
	"hash/fnv"
	"sort"
)

// Packet 是模拟报文,只带地址、端口、协议。
type Packet struct {
	NodeID  string // 从哪个节点进来
	SrcIP   string // 源地址(客户端或实例自身)
	SrcPort int
	DstIP   string // 目的地址(VIP / 外部地址 / 节点地址)
	DstPort int
	Proto   Protocol
}

// Verdict 报文处理结论。
type Verdict string

const (
	VForward Verdict = "FORWARD"
	VReject  Verdict = "REJECT"
)

// Result 是一次报文处理的结果。
type Result struct {
	Verdict   Verdict
	Reason    string
	ServiceID string
	BackendID string
	BackendIP string
	BackendPt int
	CTKey     CTKey
	Tracked   bool // 是否命中已有连接跟踪
	Hairpin   bool // 实例通过 VIP 访问本服务被分到自己(需求 7)
	RuleKey   RuleKey
}

func (r *Result) rejectReasonText() string { return ReasonText[r.Reason] }

// hrwPick 用最高随机权重(HRW / rendezvous hashing)在候选实例里选一个。
// 选择只依赖五元组关键字段与候选集合:集合不变则结果稳定;实例增减时
// 只有落在变化实例上的连接需要重新选择,天然把改动限制到最小。
func hrwPick(candidates []string, pktSeed string) string {
	if len(candidates) == 0 {
		return ""
	}
	best, bestHash := "", uint64(0)
	for _, ep := range candidates {
		h := fnv.New64a()
		h.Write([]byte(ep + "|" + pktSeed))
		v := h.Sum64()
		if best == "" || v > bestHash {
			best, bestHash = ep, v
		}
	}
	return best
}

// Process 处理一个进入节点的报文。规则匹配 -> 连接跟踪 -> 选后端/拒绝,
// 全程在同一把读锁下完成(变更路径持写锁),报文不会读到规则中间态。
func (s *Sim) Process(p Packet) Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.processLocked(p)
}

func (s *Sim) processLocked(p Packet) Result {
	node, ok := s.nodes[p.NodeID]
	_ = node
	if !ok {
		return Result{Verdict: VReject, Reason: ReasonNoRule}
	}
	rules := s.rules[p.NodeID]
	ct := s.conntrack[p.NodeID]
	rk := RuleKey{ListenIP: p.DstIP, Port: p.DstPort, Proto: p.Proto}

	// 1) 连接跟踪优先:已有连接永远钉在原后端,规则变化不会让它改道。
	ck := CTKey{SrcIP: p.SrcIP, SrcPort: p.SrcPort, DstIP: p.DstIP, DstPort: p.DstPort, Proto: p.Proto}
	if e, ok := ct[ck]; ok {
		return s.trackedResult(p, e, ck, rk)
	}

	// 2) 新连接查规则表。
	rule, ok := rules[rk]
	if !ok {
		return Result{Verdict: VReject, Reason: ReasonNoRule, CTKey: ck, RuleKey: rk}
	}
	if rule.Action == ActReject {
		return Result{Verdict: VReject, Reason: rule.Reason, ServiceID: rule.ServiceID, CTKey: ck, RuleKey: rk}
	}

	// 3) HRW 选后端。种子包含完整五元组,不同连接均匀打散。
	seed := fmt.Sprintf("%s|%d|%s|%d|%s", p.SrcIP, p.SrcPort, p.DstIP, p.DstPort, p.Proto)
	epID := hrwPick(rule.Endpoints, seed)
	ep := s.endpoints[epID]
	if ep == nil || !ep.Alive {
		// 规则尚未刷新的极端窗口:不允许把报文送到不存在的实例(需求 8)。
		return Result{Verdict: VReject, Reason: ReasonBackendGone, ServiceID: rule.ServiceID, CTKey: ck, RuleKey: rk}
	}

	ip := ep.IPv4
	if rule.Family == V6 {
		ip = ep.IPv6
	}
	hairpin := s.epOwnsIP(epID, p.SrcIP)

	entry := &CTEntry{
		Key: ck, ServiceID: rule.ServiceID, BackendID: epID,
		BackendIP: ip, BackendPt: backendPort(rule), Proto: p.Proto,
		State: CTEstablished, LocalOnly: !rule.ScopeAll,
		CreatedAt: s.now(), LastSeen: s.now(),
	}
	ct[ck] = entry

	return Result{
		Verdict: VForward, ServiceID: rule.ServiceID, BackendID: epID,
		BackendIP: ip, BackendPt: entry.BackendPt, CTKey: ck,
		Hairpin: hairpin, RuleKey: rk,
	}
}

// trackedResult 处理命中连接跟踪的后续报文。
func (s *Sim) trackedResult(p Packet, e *CTEntry, ck CTKey, rk RuleKey) Result {
	e.LastSeen = s.now()
	base := Result{
		Verdict: VForward, Tracked: true, ServiceID: e.ServiceID,
		BackendID: e.BackendID, BackendIP: e.BackendIP, BackendPt: e.BackendPt,
		CTKey: ck, RuleKey: rk,
		Hairpin: s.epOwnsIP(e.BackendID, p.SrcIP),
	}
	if e.State == CTClosed {
		return Result{Verdict: VReject, Reason: ReasonConnClosed, ServiceID: e.ServiceID, CTKey: ck, RuleKey: rk}
	}
	ep := s.endpoints[e.BackendID]
	if ep == nil || !ep.Alive {
		// 后端已删除:绝不再往它那里送。
		// 有连接协议(TCP)记录保留,报文明确拒绝,等 FIN 自然结束(需求 6)。
		// 注意 Tracked 仍为 true:记录确实还在,只是后端没了。
		return Result{
			Verdict: VReject, Tracked: true, Reason: ReasonBackendGone,
			ServiceID: e.ServiceID, BackendID: e.BackendID, CTKey: ck, RuleKey: rk,
		}
	}
	return base
}

func backendPort(r *Rule) int {
	// 模拟里后端实例复用服务端口。
	if r.Key.Port == 0 {
		return 0
	}
	return r.Key.Port
}

// epOwnsIP 判断源地址是否属于某实例(用于 hairpin 识别)。
func (s *Sim) epOwnsIP(epID, ip string) bool {
	ep := s.endpoints[epID]
	if ep == nil {
		return false
	}
	return ep.IPv4 == ip || ep.IPv6 == ip
}

// CloseConnection 模拟有连接协议的正常挥手,连接跟踪记录删除。
func (s *Sim) CloseConnection(nodeID string, ck CTKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ct := s.conntrack[nodeID]
	if _, ok := ct[ck]; !ok {
		return false
	}
	delete(ct, ck)
	return true
}

// SendFin 模拟 FIN:记录进入 FIN_WAIT,随后由 ReapFinished 清理。
func (s *Sim) SendFin(nodeID string, ck CTKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.conntrack[nodeID][ck]; ok {
		e.State = CTFinWait
		e.LastSeen = s.now()
	}
}

// ReapFinished 清掉 FIN_WAIT 的有连接记录,代表连接自然结束。
func (s *Sim) ReapFinished(nodeID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	ct := s.conntrack[nodeID]
	n := 0
	for k, e := range ct {
		if e.State == CTFinWait {
			delete(ct, k)
			n++
		}
	}
	return n
}

// SnapshotCT 导出某节点连接跟踪(供网页/自测)。
func (s *Sim) SnapshotCT(nodeID string) []CTEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ct := s.conntrack[nodeID]
	out := make([]CTEntry, 0, len(ct))
	for _, e := range ct {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].BackendID != out[j].BackendID {
			return out[i].BackendID < out[j].BackendID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}
