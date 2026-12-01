package sim

import (
	"fmt"
	"sort"
	"time"
)

// ---- 地址分配(确定性,不依赖随机数) ----
//
// 地址段划分,保证全集群不冲突:
//
//	203.0.0.x      服务 IPv4 VIP / 外部地址
//	10.0.0.x       节点 IPv4 地址
//	10.10.x.x      实例 IPv4 地址
//	192.0.x.x      模拟客户端 IPv4
//	2001:db8:*     服务/实例 IPv6
//	fd00:*         节点 IPv6
func (s *Sim) allocVIP4() string {
	s.ipSeq++
	return fmt.Sprintf("203.0.0.%d", s.ipSeq)
}

func (s *Sim) allocVIP6() string {
	s.ipSeq++
	return fmt.Sprintf("2001:db8:v%x::1", s.ipSeq)
}

// nodeIPv4 / nodeIPv6 由节点序号派生,地址稳定。
func nodeIPv4(idx int) string { return fmt.Sprintf("10.0.0.%d", idx+1) }
func nodeIPv6(idx int) string { return fmt.Sprintf("fd00:node%d::1", idx+1) }

// epIPv4 / epIPv6 由实例序号派生。
func epIPv4(seq int) string { return fmt.Sprintf("10.10.%d.%d", (seq>>8)&0xff, seq&0xff) }
func epIPv6(seq int) string { return fmt.Sprintf("fd00:ep%x::1", seq) }

// CreateService 新建服务。wantV4/wantV6 决定它是否拥有对应地址族的 VIP。
func (s *Sim) CreateService(name string, port, nodePort int, proto Protocol, wantV4, wantV6, localOnly bool) *Service {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.svcSeq++
	id := fmt.Sprintf("svc-%d", s.svcSeq)
	svc := &Service{
		ID:           id,
		Name:         name,
		Port:         port,
		NodePort:     nodePort,
		Proto:        proto,
		External:     map[string]bool{},
		Endpoints:    map[string]bool{},
		EnabledNodes: map[string]bool{},
		LocalOnly:    localOnly,
	}
	if wantV4 {
		svc.VIP4 = s.allocVIP4()
		s.listenOwn[svc.VIP4] = id
	}
	if wantV6 {
		svc.VIP6 = s.allocVIP6()
		s.listenOwn[svc.VIP6] = id
	}
	s.services[id] = svc
	s.syncLocked("create-service:" + name)
	return svc
}

// DeleteService 删除服务及其全部实例和监听地址。
func (s *Sim) DeleteService(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.serviceLocked(id)
	if svc == nil {
		return
	}
	for epID := range svc.Endpoints {
		s.removeEndpointLocked(epID, false)
	}
	if svc.VIP4 != "" {
		delete(s.listenOwn, svc.VIP4)
	}
	if svc.VIP6 != "" {
		delete(s.listenOwn, svc.VIP6)
	}
	for ip := range svc.External {
		delete(s.listenOwn, ip)
	}
	delete(s.services, id)
	s.syncLocked("delete-service:" + id)
}

// AddExternalIP 给服务增加一个外部地址,立刻在各节点生成等价规则。
func (s *Sim) AddExternalIP(serviceID, ip string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.serviceLocked(serviceID)
	if svc == nil {
		return fmt.Errorf("service %s not found", serviceID)
	}
	if owner, ok := s.listenOwn[ip]; ok && owner != serviceID {
		return fmt.Errorf("ip %s already owned by %s", ip, owner)
	}
	if svc.External[ip] {
		return nil
	}
	svc.External[ip] = true
	s.listenOwn[ip] = serviceID
	s.syncLocked("add-external:" + ip)
	return nil
}

// RemoveExternalIP 摘掉外部地址,对应规则随即删除。
func (s *Sim) RemoveExternalIP(serviceID, ip string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.serviceLocked(serviceID)
	if svc == nil || !svc.External[ip] {
		return
	}
	delete(svc.External, ip)
	delete(s.listenOwn, ip)
	s.syncLocked("remove-external:" + ip)
}

// SetServiceNodes 限制服务只在给定节点开放;空切片表示全节点开放。
func (s *Sim) SetServiceNodes(serviceID string, nodes []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.serviceLocked(serviceID)
	if svc == nil {
		return
	}
	svc.EnabledNodes = map[string]bool{}
	for _, n := range nodes {
		if _, ok := s.nodes[n]; ok {
			svc.EnabledNodes[n] = true
		}
	}
	s.syncLocked("set-service-nodes:" + serviceID)
}

// AddEndpoint 在指定节点上创建一个后端实例。families 决定它拿 v4/v6 哪些地址;
// 只有一种地址的实例只会进入对应地址族的规则。
func (s *Sim) AddEndpoint(serviceID, nodeID string, families ...Family) (*Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.serviceLocked(serviceID)
	if svc == nil {
		return nil, fmt.Errorf("service %s not found", serviceID)
	}
	if _, ok := s.nodes[nodeID]; !ok {
		return nil, fmt.Errorf("node %s not found", nodeID)
	}
	seq := s.epSeq + 1
	s.epSeq = seq
	id := fmt.Sprintf("ep-%d", seq)
	ep := &Endpoint{
		ID:        id,
		ServiceID: serviceID,
		NodeID:    nodeID,
		Alive:     true,
		Families:  families,
	}
	for _, f := range families {
		switch f {
		case V4:
			ep.IPv4 = epIPv4(seq)
		case V6:
			ep.IPv6 = epIPv6(seq)
		}
	}
	s.endpoints[id] = ep
	s.svcByEP[id] = serviceID
	svc.Endpoints[id] = true
	s.syncLocked("add-endpoint:" + id)
	return ep, nil
}

// RemoveEndpoint 删除实例。syncLocked 会顺带清理它的无连接协议跟踪记录,
// 有连接协议的记录保留到连接自然结束。
func (s *Sim) RemoveEndpoint(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeEndpointLocked(id, true)
}

func (s *Sim) removeEndpointLocked(id string, doSync bool) {
	svcID, ok := s.svcByEP[id]
	if !ok {
		return
	}
	delete(s.endpoints, id)
	delete(s.svcByEP, id)
	if svc := s.services[svcID]; svc != nil {
		delete(svc.Endpoints, id)
	}
	if doSync {
		s.syncLocked("remove-endpoint:" + id)
	}
}

// ---- 期望状态 -> 节点规则 ----

// candidateEndpoints 返回服务在指定地址族、指定节点范围下的存活实例。
// scopeAll=true 取服务全量;false 只取本节点实例。
func (s *Sim) candidateEndpoints(svc *Service, fam Family, nodeID string, scopeAll bool) []string {
	out := []string{}
	for epID := range svc.Endpoints {
		ep := s.endpoints[epID]
		if ep == nil || !ep.Alive {
			continue
		}
		if !scopeAll && ep.NodeID != nodeID {
			continue
		}
		hasFamily := false
		for _, f := range ep.Families {
			if f == fam {
				hasFamily = true
			}
		}
		if !hasFamily {
			continue
		}
		out = append(out, epID)
	}
	sort.Strings(out)
	return out
}

// rulesForService 计算一个服务在一个节点上的全部规则。
func (s *Sim) rulesForService(svc *Service, nodeID string) map[RuleKey]*Rule {
	rules := map[RuleKey]*Rule{}

	// 需求 3:服务未在本节点开放 -> 对它所有监听地址显式拒绝,
	// 报文不会石沉大海。
	if !svc.openOn(nodeID) {
		listen := svc.listenIPs()
		for _, ip := range listen {
			key := RuleKey{ip, svc.Port, svc.Proto}
			rules[key] = &Rule{
				Key: key, ServiceID: svc.ID, Action: ActReject,
				Reason: ReasonServiceDisabled, Ingress: ingressOf(ip, svc),
				Family: familyOf(ip),
			}
		}
		// 节点端口同样拒绝(需求 3:不允许报文石沉大海)。
		for _, nip := range s.nodeListenIPs(nodeID) {
			key := RuleKey{nip, svc.NodePort, svc.Proto}
			rules[key] = &Rule{
				Key: key, ServiceID: svc.ID, Action: ActReject,
				Reason: ReasonServiceDisabled, Ingress: "nodeport", Family: familyOf(nip),
			}
		}
		return rules
	}

	// VIP 与 ExternalIP:入口等价,候选范围是服务全量实例。
	for _, ip := range svc.listenIPs() {
		fam := familyOf(ip)
		key := RuleKey{ip, svc.Port, svc.Proto}
		eps := s.candidateEndpoints(svc, fam, nodeID, true)
		r := s.serviceRule(svc, key, eps, ingressOf(ip, svc), fam, true, nodeID)
		r.Key = key
		rules[key] = r
	}

	// 节点端口:LocalOnly 时只允许本节点实例,本节点没有就拒绝(需求 5)。
	for _, nip := range s.nodeListenIPs(nodeID) {
		fam := familyOf(nip)
		key := RuleKey{nip, svc.NodePort, svc.Proto}
		scopeAll := !svc.LocalOnly
		eps := s.candidateEndpoints(svc, fam, nodeID, scopeAll)
		r := s.serviceRule(svc, key, eps, "nodeport", fam, scopeAll, nodeID)
		r.Key = key
		rules[key] = r
	}
	return rules
}

func familyOf(ip string) Family {
	if isV6(ip) {
		return V6
	}
	return V4
}

func (s *Sim) serviceRule(svc *Service, key RuleKey, eps []string, ingress string, fam Family, scopeAll bool, nodeID string) *Rule {
	if len(eps) > 0 {
		return &Rule{
			ServiceID: svc.ID, Action: ActForward, Ingress: ingress,
			Family: fam, ScopeAll: scopeAll, Endpoints: eps,
		}
	}
	// 没有候选实例时区分三种明确原因(需求 2/4/5)。
	reason := ReasonNoEndpoint
	switch {
	case ingress == "nodeport" && svc.LocalOnly:
		reason = ReasonNoLocalEndpoint
	case svc.backendCount(s) == 0:
		reason = ReasonNoEndpoint // 整个服务一个实例都没有
	default:
		reason = ReasonNoEndpointFamily // 有实例但不在这个地址族/范围内
	}
	return &Rule{
		ServiceID: svc.ID, Action: ActReject, Reason: reason,
		Ingress: ingress, Family: fam, ScopeAll: scopeAll,
	}
}

func (svc *Service) backendCount(s *Sim) int {
	n := 0
	for id := range svc.Endpoints {
		if ep := s.endpoints[id]; ep != nil && ep.Alive {
			n++
		}
	}
	return n
}

// listenIPs 返回 VIP + 外部地址(确定性排序)。
func (svc *Service) listenIPs() []string {
	ips := make([]string, 0, len(svc.External)+2)
	if svc.VIP4 != "" {
		ips = append(ips, svc.VIP4)
	}
	if svc.VIP6 != "" {
		ips = append(ips, svc.VIP6)
	}
	for ip := range svc.External {
		ips = append(ips, ip)
	}
	sort.Strings(ips)
	return ips
}

func ingressOf(ip string, svc *Service) string {
	if ip == svc.VIP4 || ip == svc.VIP6 {
		return "vip"
	}
	return "external"
}

// nodeListenIPs 节点自身的 v4/v6 地址(有哪个族返回哪个)。
func (s *Sim) nodeListenIPs(nodeID string) []string {
	idx := 0
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for i, id := range ids {
		if id == nodeID {
			idx = i
		}
	}
	return []string{nodeIPv4(idx), nodeIPv6(idx)}
}

// nodeIndex 节点在稳定排序中的序号。
func (s *Sim) nodeIndex(nodeID string) int {
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for i, id := range ids {
		if id == nodeID {
			return i
		}
	}
	return -1
}

func isV6(ip string) bool {
	for _, c := range ip {
		if c == ':' {
			return true
		}
	}
	return false
}

// desiredRules 编译某个节点的完整期望规则表。
func (s *Sim) desiredRules(nodeID string) map[RuleKey]*Rule {
	desired := map[RuleKey]*Rule{}
	ids := make([]string, 0, len(s.services))
	for id := range s.services {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		for k, r := range s.rulesForService(s.services[id], nodeID) {
			desired[k] = r
		}
	}
	return desired
}

// DiffRules 对比两张规则表,返回需要增/删/改的条目(导出供基准测试使用)。
func DiffRules(old, desired map[RuleKey]*Rule) (adds, updates []*Rule, removes []RuleKey) {
	for k, nr := range desired {
		or, ok := old[k]
		if !ok {
			adds = append(adds, nr)
			continue
		}
		if !sameRule(or, nr) {
			updates = append(updates, nr)
		}
	}
	for k := range old {
		if _, ok := desired[k]; !ok {
			removes = append(removes, k)
		}
	}
	sortRules(adds)
	sortRules(updates)
	sort.Slice(removes, func(i, j int) bool {
		if removes[i].ListenIP != removes[j].ListenIP {
			return removes[i].ListenIP < removes[j].ListenIP
		}
		if removes[i].Port != removes[j].Port {
			return removes[i].Port < removes[j].Port
		}
		return removes[i].Proto < removes[j].Proto
	})
	return
}

func sortRules(rs []*Rule) {
	sort.Slice(rs, func(i, j int) bool {
		a, b := rs[i].Key, rs[j].Key
		if a.ListenIP != b.ListenIP {
			return a.ListenIP < b.ListenIP
		}
		if a.Port != b.Port {
			return a.Port < b.Port
		}
		return a.Proto < b.Proto
	})
}

func sameRule(a, b *Rule) bool {
	if a.ServiceID != b.ServiceID || a.Action != b.Action || a.Reason != b.Reason ||
		a.Ingress != b.Ingress || a.Family != b.Family || a.ScopeAll != b.ScopeAll {
		return false
	}
	if len(a.Endpoints) != len(b.Endpoints) {
		return false
	}
	for i := range a.Endpoints {
		if a.Endpoints[i] != b.Endpoints[i] {
			return false
		}
	}
	return true
}

// syncLocked 把期望状态增量同步到所有节点的规则表,并清理死亡实例的
// 无连接协议连接跟踪记录。调用方必须持有写锁。
func (s *Sim) syncLocked(reason string) {
	start := s.now()
	s.seq++
	stat := UpdateStat{Seq: s.seq, At: start, Reason: reason}

	// svcByEP 中存在的实例才是存活的;删除路径会先从 svcByEP 摘掉。
	live := map[string]bool{}
	for id := range s.svcByEP {
		live[id] = true
	}

	total := 0
	for nodeID := range s.nodes {
		desired := s.desiredRules(nodeID)
		adds, updates, removes := DiffRules(s.rules[nodeID], desired)
		for _, r := range adds {
			rr := *r
			rr.Key = r.Key
			s.rules[nodeID][r.Key] = &rr
		}
		for _, r := range updates {
			rr := *r
			rr.Key = r.Key
			s.rules[nodeID][r.Key] = &rr
		}
		for _, k := range removes {
			delete(s.rules[nodeID], k)
		}
		stat.Added += len(adds)
		stat.Updated += len(updates)
		stat.Removed += len(removes)
		total += len(s.rules[nodeID])

		// 需求 6:后端实例删掉后,指向它的 UDP(无连接)记录立刻清掉;
		// TCP(有连接)记录保留,等连接自然结束。
		ct := s.conntrack[nodeID]
		for k, e := range ct {
			if live[e.BackendID] {
				continue
			}
			if e.Proto == UDP {
				delete(ct, k)
				stat.UDPFlush++
			}
		}
	}

	stat.Nanos = s.now().Sub(start).Nanoseconds()
	stat.Millis = float64(stat.Nanos) / 1e6
	stat.RuleTotal = total
	s.stats = append(s.stats, stat)
}

// Clock 允许自测/演示注入逻辑时钟。
func (s *Sim) Clock(fn func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = fn
}
