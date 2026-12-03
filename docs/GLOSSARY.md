# Glossary / 术语表

A6API Router 看板用到的核心概念。术语保留英文原文，解释用中文。

## Scoring / 评分

**S（unified score，统一分）**
引擎给每个渠道算出的唯一最终分，**越小越好**。它把有效成本、缓存折扣、成功率、首字与吞吐因子、可选的本机近期惩罚合成为一个数，用来横向比较渠道，也用来定义“最优”。

**eff_cost（effective cost，有效成本）**
按标准工作负载折算后的成本，已计入缓存命中带来的折扣。它不是挂牌价，而是“实际跑这个负载要花多少”。

## Market and pool / 市场与池

**market quote（市场报价）**
市场上可报价的渠道条目。同一模型可能有多个报价；报价不等于入选，也不保证合格。

**pool member（池成员）**
当前路由池中真正被选中的渠道。`S_pool` 取自池内最优成员。

**selected / not selected（已选 / 未选）**
图表统计口径：`selected` 是池成员且有坐标的报价；`not selected` 是可报价但不在池内。

**missing coordinates（缺坐标）**
渠道存在但没有可用的成本或首字数据，无法落在二维图上。缺数据保持未知，不按 0 处理。

**ineligible-in-pool（池内不合格）**
已进入池、但不满足当前合格条件的渠道。它是一个需要关注的计数，不是正常状态。

## Deviation / 偏差

**S_opt（market optimum，市场最优）**
全市场合格渠道中的最低分，分母基准。

**deviation ratio（偏差比值）**
`S_pool / S_opt`，页面显示为 `×`。等于 1 表示池内已是最优。

**gap（差距）**
`g = S_pool / S_opt - 1`，`gapPct = g × 100`。`g ≤ 5%` 属于最优带。

**replacement gain（替换收益）**
`R = 1 - S_opt / S_pool = g / (1 + g)`。换成最优渠道预计能省下的比例；`R ≥ 10%` 记为 deviated（可优化）。

## Charts / 图表

**Pareto boundary（帕累托前沿）**
成本与 TTFT 两个轴上不被同时支配的渠道集合，图中金色曲线。**它不是 `S` 最优集合**：`S` 还包含成功率、吞吐与近期惩罚，最优渠道可能不在前沿上。

## Freshness / 新鲜度

**local snapshot（本地快照）**
页面读取的本地状态文件。打开页面、点刷新都只读它，不直接访问远端。

**remote refresh（远端刷新）**
后台调度器（默认每 10 分钟）访问 A6API、重算市场与评分并写回快照。快照过期由 `statusStaleAfterSec` 判定。

**optimize cooldown / busy（优化冷却 / 忙）**
自动优化任务的节流状态：`cooldown` 表示刚跑过、等待间隔；`busy` 表示上一轮仍在执行，本轮跳过而不是排队堆积。
