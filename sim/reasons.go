package sim

// 拒绝原因码。网页与自测都用这一套稳定标识,中文解释在前端映射。
const (
	// ReasonNoRule 目标地址/端口上没有任何服务监听,报文无人接收。
	ReasonNoRule = "NO_LISTENER"
	// ReasonServiceDisabled 服务未在本节点开放(需求 3)。
	ReasonServiceDisabled = "SERVICE_DISABLED_ON_NODE"
	// ReasonNoEndpoint 服务当前一个存活后端实例都没有(需求 2)。
	ReasonNoEndpoint = "NO_ENDPOINT"
	// ReasonNoEndpointFamily 服务有实例,但该地址族(v4/v6)下没有实例(需求 4)。
	ReasonNoEndpointFamily = "NO_FAMILY_ENDPOINT"
	// ReasonNoLocalEndpoint LocalOnly 服务在本节点没有实例(需求 5)。
	ReasonNoLocalEndpoint = "NO_LOCAL_ENDPOINT"
	// ReasonBackendGone 连接跟踪记录指向的后端实例已被删除(需求 6/8)。
	ReasonBackendGone = "BACKEND_REMOVED"
	// ReasonConnClosed 连接已关闭。
	ReasonConnClosed = "CONNECTION_CLOSED"
)

// ReasonText 原因码 -> 中文说明。
var ReasonText = map[string]string{
	ReasonNoRule:           "该地址端口没有服务监听",
	ReasonServiceDisabled:  "服务未在本节点开放,直接拒绝",
	ReasonNoEndpoint:       "服务当前没有任何存活后端实例",
	ReasonNoEndpointFamily: "该地址族下没有可用后端实例",
	ReasonNoLocalEndpoint:  "节点端口仅转发本节点实例,本节点无实例",
	ReasonBackendGone:      "连接原后端实例已删除,等待连接结束",
	ReasonConnClosed:       "连接已关闭",
}
