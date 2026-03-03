# Interview Report
- experiment: danmaku_hotspot | timestamp: 20260303_013919
- workload: scripts/bench/workloads/danmaku_hotspot_50.json scripts/bench/workloads/danmaku_hotspot_80.json scripts/bench/workloads/danmaku_hotspot_95.json | scale: requests=1500,concurrency=8,limit=50
- qps_ratio: 0.613x (kv_on/mysql_only)
- p95(mysql->kv): 9.83 -> 20.50 | p99(mysql->kv): 12.17 -> 27.00
- mysql_queries_ps_drop: 74.22% (1379.97 -> 355.72)
- kv_evidence: kv_hit_rate=1.00000, fallback_rate=0.00000, anchor_fixed=na
- result_root: /home/zhengpan/share/Linux/chapter_11/spark_push_3.2/results/bench/danmaku_hotspot/20260303_013919
