package sim

import "testing"

// TestSelfTest 固定种子全量自测(七项需求 + 不改道 + 零僵尸报文 + 增量基准)。
func TestSelfTest(t *testing.T) {
	rep := RunSelfTest(t, 20261202)
	t.Logf("自测完成: 检查项=%d 规则更新次数=%d 最大单次更新耗时=%.4fms 累计改动条目=%d",
		len(rep.Checks), rep.Updates, rep.MaxUpdateMillis, rep.TotalChangeStrips)
	if b := rep.Benchmark; b != nil {
		t.Logf("增量基准: 单节点 %d 条规则仅改 %d 条, 增量 %.1fus vs 全量重建 %.1fus (%.1fx)",
			b.RulesPerNode, b.ChangedStrips, b.IncrementalUs, b.FullRebuildUs, b.Speedup)
	}
	if !rep.Passed {
		for _, f := range rep.Failures {
			t.Errorf("FAIL: %s", f)
		}
		t.Fatalf("自测失败共 %d 项", len(rep.Failures))
	}
}

// TestSelfTestDeterministic 换一个种子同样必须全绿,且同种子两次结果一致。
func TestSelfTestDeterministic(t *testing.T) {
	r1 := RunSelfTest(nil, 42)
	r2 := RunSelfTest(nil, 42)
	r3 := RunSelfTest(nil, 7)
	if !r1.Passed || !r2.Passed || !r3.Passed {
		t.Fatalf("多种子自测失败: %d/%d/%d failures", len(r1.Failures), len(r2.Failures), len(r3.Failures))
	}
	if r1.TotalChangeStrips != r2.TotalChangeStrips || r1.Updates != r2.Updates {
		t.Fatalf("固定种子结果不确定: %+v vs %+v", r1.TotalChangeStrips, r2.TotalChangeStrips)
	}
}
