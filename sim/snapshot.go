package sim

import "sort"

// ServiceView 网页上一个服务的完整视图。
type ServiceView struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Port         int      `json:"port"`
	NodePort     int      `json:"nodePort"`
	Proto        Protocol `json:"proto"`
	VIP4         string   `json:"vip4,omitempty"`
	VIP6         string   `json:"vip6,omitempty"`
	External     []string `json:"external"`
	LocalOnly    bool     `json:"localOnly"`
	EnabledNodes []string `json:"enabledNodes"`
	AllNodes     bool     `json:"allNodes"`
	Endpoints    []EPView `json:"endpoints"`
}

// EPView 实例视图。
type EPView struct {
	ID       string   `json:"id"`
	NodeID   string   `json:"nodeId"`
	IPv4     string   `json:"ipv4,omitempty"`
	IPv6     string   `json:"ipv6,omitempty"`
	Families []Family `json:"families"`
	Alive    bool     `json:"alive"`
}

// RuleView 规则视图(带键字段,前端可直接渲染)。
type RuleView struct {
	ListenIP   string   `json:"listenIp"`
	Port       int      `json:"port"`
	Proto      Protocol `json:"proto"`
	ServiceID  string   `json:"serviceId"`
	Action     Action   `json:"action"`
	Reason     string   `json:"reason,omitempty"`
	ReasonText string   `json:"reasonText,omitempty"`
	Ingress    string   `json:"ingress"`
	Family     Family   `json:"family"`
	ScopeAll   bool     `json:"scopeAll"`
	Endpoints  []string `json:"endpoints"`
}

// CTView 连接跟踪视图。
type CTView struct {
	SrcIP     string   `json:"srcIp"`
	SrcPort   int      `json:"srcPort"`
	DstIP     string   `json:"dstIp"`
	DstPort   int      `json:"dstPort"`
	Proto     Protocol `json:"proto"`
	ServiceID string   `json:"serviceId"`
	BackendID string   `json:"backendId"`
	BackendIP string   `json:"backendIp"`
	State     CTState  `json:"state"`
	LocalOnly bool     `json:"localOnly"`
}

// NodeView 节点视图(含规则与连接跟踪)。
type NodeView struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Rules     []RuleView `json:"rules"`
	Conntrack []CTView   `json:"conntrack"`
	CTTotal   int        `json:"ctTotal"`
}

// Snapshot 整个模拟器某一时刻的状态。
type Snapshot struct {
	Nodes      []NodeView        `json:"nodes"`
	Services   []ServiceView     `json:"services"`
	Stats      []UpdateStat      `json:"stats"`
	ReasonText map[string]string `json:"reasonText"`
}

// Snapshot 取整集群快照。ctLimit 限制每个节点返回的连接跟踪条数(网页用),
// 总数仍通过 CTTotal 返回;<=0 表示不限制。
func (s *Sim) Snapshot(ctLimit int) Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := Snapshot{ReasonText: ReasonText}

	// 节点按 ID 稳定排序。
	nodeIDs := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	for _, nid := range nodeIDs {
		nv := NodeView{ID: nid, Name: s.nodes[nid].Name}
		ruleMap := s.rules[nid]
		keys := make([]RuleKey, 0, len(ruleMap))
		for k := range ruleMap {
			keys = append(keys, k)
		}
		sortRuleKeys(keys)
		for _, k := range keys {
			r := ruleMap[k]
			rv := RuleView{
				ListenIP: k.ListenIP, Port: k.Port, Proto: k.Proto,
				ServiceID: r.ServiceID, Action: r.Action, Reason: r.Reason,
				ReasonText: ReasonText[r.Reason], Ingress: r.Ingress,
				Family: r.Family, ScopeAll: r.ScopeAll,
				Endpoints: append([]string{}, r.Endpoints...),
			}
			nv.Rules = append(nv.Rules, rv)
		}

		ct := s.conntrack[nid]
		nv.CTTotal = len(ct)
		ctKeys := make([]CTKey, 0, len(ct))
		for k := range ct {
			ctKeys = append(ctKeys, k)
		}
		sort.Slice(ctKeys, func(i, j int) bool {
			a, b := ctKeys[i], ctKeys[j]
			if a.SrcIP != b.SrcIP {
				return a.SrcIP < b.SrcIP
			}
			return a.SrcPort < b.SrcPort
		})
		for i, k := range ctKeys {
			if ctLimit > 0 && i >= ctLimit {
				break
			}
			e := ct[k]
			nv.Conntrack = append(nv.Conntrack, CTView{
				SrcIP: k.SrcIP, SrcPort: k.SrcPort, DstIP: k.DstIP,
				DstPort: k.DstPort, Proto: k.Proto, ServiceID: e.ServiceID,
				BackendID: e.BackendID, BackendIP: e.BackendIP,
				State: e.State, LocalOnly: e.LocalOnly,
			})
		}
		snap.Nodes = append(snap.Nodes, nv)
	}

	svcIDs := make([]string, 0, len(s.services))
	for id := range s.services {
		svcIDs = append(svcIDs, id)
	}
	sort.Strings(svcIDs)
	for _, id := range svcIDs {
		svc := s.services[id]
		v := ServiceView{
			ID: svc.ID, Name: svc.Name, Port: svc.Port, NodePort: svc.NodePort,
			Proto: svc.Proto, VIP4: svc.VIP4, VIP6: svc.VIP6,
			External: sortedSet(svc.External), LocalOnly: svc.LocalOnly,
			EnabledNodes: sortedSet(svc.EnabledNodes), AllNodes: len(svc.EnabledNodes) == 0,
		}
		epIDs := sortedSet(svc.Endpoints)
		for _, eid := range epIDs {
			ep := s.endpoints[eid]
			if ep == nil {
				continue
			}
			v.Endpoints = append(v.Endpoints, EPView{
				ID: ep.ID, NodeID: ep.NodeID, IPv4: ep.IPv4, IPv6: ep.IPv6,
				Families: append([]Family{}, ep.Families...), Alive: ep.Alive,
			})
		}
		snap.Services = append(snap.Services, v)
	}

	stats := append([]UpdateStat{}, s.stats...)
	snap.Stats = stats
	return snap
}

func sortRuleKeys(keys []RuleKey) {
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.ListenIP != b.ListenIP {
			return a.ListenIP < b.ListenIP
		}
		if a.Port != b.Port {
			return a.Port < b.Port
		}
		return a.Proto < b.Proto
	})
}

// ---- 供自测使用的只读访问器 ----

func (s *Sim) NodeIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (s *Sim) Service(id string) (*Service, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	svc, ok := s.services[id]
	return svc, ok
}

func (s *Sim) Endpoint(id string) (*Endpoint, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ep, ok := s.endpoints[id]
	return ep, ok
}

func (s *Sim) NodeIPs(nodeID string) (v4, v6 string) {
	idx := s.nodeIndex(nodeID)
	return nodeIPv4(idx), nodeIPv6(idx)
}

func (s *Sim) StatsCopy() []UpdateStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]UpdateStat{}, s.stats...)
}

func (s *Sim) RuleCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, m := range s.rules {
		n += len(m)
	}
	return n
}

func (s *Sim) CTCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, m := range s.conntrack {
		n += len(m)
	}
	return n
}
