# Interview Report
- experiment: profiles | timestamp: 20260303_011851
- workload:  | scale: requests=derived_from_workloads,concurrency=derived_from_workers,limit=by_workload
- qps_ratio: 1.089x (kv_on/mysql_only)
- p95(mysql->kv): 26.25 -> 54.00 | p99(mysql->kv): 38.67 -> 76.50
- mysql_queries_ps_drop: 95.74% (1843.54 -> 78.48)
- kv_evidence: kv_hit_rate=1.00000, fallback_rate=0.00000, anchor_fixed=na
- result_root: /home/zhengpan/share/Linux/chapter_11/spark_push_3.2/results/bench/profiles/20260303_011851
