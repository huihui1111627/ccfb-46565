// Package sim 在一个进程内模拟容器平台节点上的转发规则生成与报文转发。
//
// 平台侧有一组服务(Service),每个服务有虚拟地址(VIP,可 v4/v6 双栈)、
// 一组外部地址(ExternalIP,语义与 VIP 相同)、一组后端实例(Endpoint)。
// 组件在每个节点(Node)上把期望状态编译成转发规则(Rule),并通过增量
// diff 写入节点规则表;报文经过节点时先查连接跟踪表,未命中再按规则选
// 后端(HRW 一致性哈希),选定后写入连接跟踪,之后该连接始终钉在同一实例。
package sim

import (
	"sort"
	"sync"
	"time"
)

// Protocol 只模拟 TCP / UDP 两种 L4 协议。
type Protocol string

const (
	TCP Protocol = "TCP"
	UDP Protocol = "UDP"
)

// Action 是规则命中后的动作。
type Action string

const (
	// ActForward 转发到 Rule.Endpoints 中的某个实例。
	ActForward Action = "FORWARD"
	// ActReject 直接拒绝,Reason 给出明确原因。
	ActReject Action = "REJECT"
)

// Node 是一个节点。节点之间规则表与连接跟踪表互相独立。
type Node struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Endpoint 是一个后端实例。
type Endpoint struct {
	ID        string `json:"id"`
	ServiceID string `json:"serviceId"`
	NodeID    string `json:"nodeId"`
	IPv4      string `json:"ipv4,omitempty"`
	IPv6      string `json:"ipv6,omitempty"`
	// Families 是该实例支持的地址族,取自它拥有的地址。
	Families []Family `json:"families"`
	Alive    bool     `json:"alive"`
}

// Service 是平台侧一个服务的期望状态。
type Service struct {
	ID       string
	Name     string
	Port     int // 服务端口(VIP / ExternalIP 监听端口)
	NodePort int // 节点端口(从节点 IP 进来的流量)
	Proto    Protocol
	VIP4     string          // 虚拟地址 v4,可能为空
	VIP6     string          // 虚拟地址 v6,可能为空
	External map[string]bool // 外部地址集合(与 VIP 等价分流),可随时增减
	// Endpoints 服务的全部后端实例 ID。
	Endpoints map[string]bool
	// EnabledNodes 为空表示全节点开放;非空时只在这些节点开放,
	// 其余节点上访问该服务的虚拟地址一律显式拒绝。
	EnabledNodes map[string]bool
	// LocalOnly 为 true 时节点端口进来的流量只转本节点实例。
	LocalOnly bool
}

// Family 地址族。
type Family string

const (
	V4 Family = "v4"
	V6 Family = "v6"
)

// RuleKey 是节点规则表的键。同一节点上 (监听地址, 端口, 协议) 唯一。
type RuleKey struct {
	ListenIP string
	Port     int
	Proto    Protocol
}

// Rule 是节点上的一条转发规则。
type Rule struct {
	Key RuleKey `json:"-"`

	ServiceID string `json:"serviceId"`
	Action    Action `json:"action"`
	Reason    string `json:"reason,omitempty"`
	// Ingress 标识入口类型:vip / external / nodeport。
	Ingress string `json:"ingress"`
	Family  Family `json:"family"`
	// ScopeAll 为 true 时候选是服务全量实例;false 时只允许本节点实例。
	ScopeAll bool `json:"scopeAll"`
	// Endpoints 是该规则当前可选的后端实例 ID(按地址族与节点范围过滤)。
	Endpoints []string `json:"endpoints"`
}

// CTKey 是连接跟踪表的五元组键(本模拟里报文只有地址/端口/协议)。
type CTKey struct {
	SrcIP   string
	SrcPort int
	DstIP   string
	DstPort int
	Proto   Protocol
}

// CTState 连接跟踪状态。
type CTState string

const (
	CTEstablished CTState = "ESTABLISHED"
	CTFinWait     CTState = "FIN_WAIT"
	CTClosed      CTState = "CLOSED"
)

// CTEntry 是一条连接跟踪记录。
type CTEntry struct {
	Key       CTKey     `json:"-"`
	ServiceID string    `json:"serviceId"`
	BackendID string    `json:"backendId"`
	BackendIP string    `json:"backendIp"`
	BackendPt int       `json:"backendPort"`
	Proto     Protocol  `json:"proto"`
	State     CTState   `json:"state"`
	LocalOnly bool      `json:"localOnly"`
	CreatedAt time.Time `json:"createdAt"`
	LastSeen  time.Time `json:"lastSeen"`
}

// UpdateStat 记录一次期望状态变更引发的规则更新统计。
type UpdateStat struct {
	Seq       int       `json:"seq"`
	At        time.Time `json:"at"`
	Reason    string    `json:"reason"`
	Added     int       `json:"added"`
	Removed   int       `json:"removed"`
	Updated   int       `json:"updated"`
	UDPFlush  int       `json:"udpFlushed"` // 顺带清掉的无连接协议跟踪记录
	Nanos     int64     `json:"nanos"`
	Millis    float64   `json:"millis"`
	RuleTotal int       `json:"ruleTotal"` // 更新后全集群规则总数
}

// Sim 是整个模拟的门面,所有状态都在一把锁下变更,规则表与连接跟踪表
// 也随每次期望状态变更在同一临界区里同步,保证报文永远看不到中间态。
type Sim struct {
	mu sync.RWMutex

	rngSeed int64
	ipSeq   int // 虚拟地址分配计数
	epSeq   int // 实例 ID 单调计数,删除后绝不复用
	svcSeq  int // 服务 ID 单调计数

	nodes     map[string]*Node
	services  map[string]*Service
	endpoints map[string]*Endpoint
	svcByEP   map[string]string // endpointID -> serviceID
	listenOwn map[string]string // 监听地址(IP) -> serviceID

	// 每个节点一张规则表。
	rules map[string]map[RuleKey]*Rule
	// 每个节点一张连接跟踪表。
	conntrack map[string]map[CTKey]*CTEntry

	stats []UpdateStat
	seq   int
	now   func() time.Time
}

// New 创建模拟器并分配初始节点。
func New(seed int64, nodes []*Node) *Sim {
	s := &Sim{
		rngSeed:   seed,
		nodes:     map[string]*Node{},
		services:  map[string]*Service{},
		endpoints: map[string]*Endpoint{},
		svcByEP:   map[string]string{},
		listenOwn: map[string]string{},
		rules:     map[string]map[RuleKey]*Rule{},
		conntrack: map[string]map[CTKey]*CTEntry{},
		now:       time.Now,
	}
	for _, n := range nodes {
		s.nodes[n.ID] = n
		s.rules[n.ID] = map[RuleKey]*Rule{}
		s.conntrack[n.ID] = map[CTKey]*CTEntry{}
	}
	return s
}

// ---- 只读访问辅助(加锁由调用方负责) ----

func (s *Sim) serviceLocked(id string) *Service { return s.services[id] }

func (s *Sim) epFamilies(ep *Endpoint) []Family {
	f := []Family{}
	if ep.IPv4 != "" {
		f = append(f, V4)
	}
	if ep.IPv6 != "" {
		f = append(f, V6)
	}
	return f
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// serviceOpenOn 服务是否在指定节点开放。
func (svc *Service) openOn(nodeID string) bool {
	if len(svc.EnabledNodes) == 0 {
		return true
	}
	return svc.EnabledNodes[nodeID]
}
