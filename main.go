// Command vfwd 启动节点转发规则生成模拟器:内嵌网页 + JSON API,
// 启动时先跑一遍固定种子自测并打印结论。
package main

import (
	"embed"
	"encoding/json"
	"flag"
	"io/fs"
	"log"
	"net/http"
	"time"

	"vfwd/sim"
)

//go:embed web/index.html
var webFS embed.FS

func main() {
	addr := flag.String("addr", ":8080", "HTTP 监听地址")
	seed := flag.Int64("seed", 20261202, "演示拓扑随机种子")
	selftestOnly := flag.Bool("selftest", false, "只跑固定种子自测后退出(非零退出码表示失败)")
	flag.Parse()

	if *selftestOnly {
		rep := sim.RunSelfTest(nil, *seed)
		printReport(rep)
		if !rep.Passed {
			log.Fatalf("自测失败,共 %d 项", len(rep.Failures))
		}
		log.Printf("自测全部通过")
		return
	}

	// 启动先跑自测,把结论打到日志(网页里也可随时再跑)。
	log.Printf("启动固定种子自测 (seed=%d) ...", *seed)
	rep := sim.RunSelfTest(nil, *seed)
	printReport(rep)
	if !rep.Passed {
		log.Printf("警告:自测存在失败项,详见网页 /api/selftest")
	}

	demo := sim.NewDemo(*seed)
	stop := make(chan struct{})
	go demo.Run(800*time.Millisecond, stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/snapshot", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, demo.Snapshot(200))
	})
	mux.HandleFunc("/api/pause", func(w http.ResponseWriter, r *http.Request) {
		demo.SetPaused(true)
		writeJSON(w, map[string]bool{"paused": true})
	})
	mux.HandleFunc("/api/resume", func(w http.ResponseWriter, r *http.Request) {
		demo.SetPaused(false)
		writeJSON(w, map[string]bool{"paused": false})
	})
	mux.HandleFunc("/api/step", func(w http.ResponseWriter, r *http.Request) {
		demo.Step()
		writeJSON(w, map[string]bool{"ok": true})
	})
	mux.HandleFunc("/api/selftest", func(w http.ResponseWriter, r *http.Request) {
		// 用独立模拟器跑,不影响页面上的演示拓扑。
		writeJSON(w, sim.RunSelfTest(nil, *seed))
	})

	sub, _ := fs.Sub(webFS, "web")
	mux.Handle("/", http.FileServer(http.FS(sub)))

	log.Printf("模拟器已启动,网页地址 http://localhost%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		log.Printf("encode: %v", err)
	}
}

func printReport(rep sim.SelfTestReport) {
	log.Printf("==== 自测报告 seed=%d 步数=%d ====", rep.Seed, rep.Steps)
	log.Printf("通过检查项 %d 类,规则更新 %d 次,累计改动 %d 条,最大单次更新 %.4fms",
		len(rep.Checks), rep.Updates, rep.TotalChangeStrips, rep.MaxUpdateMillis)
	for _, c := range rep.Checks {
		mark := "OK "
		if c.Pass != c.Probes {
			mark = "FAIL"
		}
		log.Printf("  [%s] %-28s %d/%d", mark, c.Name, c.Pass, c.Probes)
	}
	if rep.Benchmark != nil {
		b := rep.Benchmark
		log.Printf("增量基准:单节点 %d 条规则改 %d 条,增量 %.1fμs vs 全量 %.1fμs (%.1fx),仅触碰变化条目=%v",
			b.RulesPerNode, b.ChangedStrips, b.IncrementalUs, b.FullRebuildUs, b.Speedup, b.IncrementalOnly)
	}
	if !rep.Passed {
		for _, f := range rep.Failures {
			log.Printf("  FAIL DETAIL: %s", f)
		}
	}
}
