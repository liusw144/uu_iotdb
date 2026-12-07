CREATE CQ s1_count_cq BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d WHERE time >= 0 and time <= 10 GROUP BY(30m) END
CREATE CQ s1_count_cq BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d END
CREATE CQ s1_count_cq_2 BEGIN SELECT count(s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE EVERY 50ms BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE -1m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 0m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 30m, -1m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 30m, 30m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 30m, 31m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 30m BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(1h) END
CREATE CQ s1_count_cq_2 RESAMPLE RANGE 30m TIMEOUT POLICY UNKNOWN BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(1h) END
CREATE CQ s1_count_cq BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
DROP CQ s1_count_cq
CREATE CQ correct_cq_1 RESAMPLE EVERY 30m BOUNDARY 0 RANGE 30m, 10m TIMEOUT POLICY BLOCKED BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ correct_cq_2 BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ correct_cq_3 RESAMPLE RANGE 30m, 0m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
CREATE CQ s1_count_cq_correct RESAMPLE EVERY 30m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
CREATE CQ show_cq_1 RESAMPLE EVERY 30m BOUNDARY 0 RANGE 30m, 10m TIMEOUT POLICY BLOCKED BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ show_cq_2 BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ show_cq_3 RESAMPLE RANGE 30m, 0m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
CREATE CQ show_cq_4 RESAMPLE EVERY 30m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
show CQS
CREATE CQ drop_cq_1 RESAMPLE EVERY 30m BOUNDARY 0 RANGE 30m, 10m TIMEOUT POLICY BLOCKED BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ drop_cq_2 BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(30m) END
CREATE CQ drop_cq_3 RESAMPLE RANGE 30m, 0m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
CREATE CQ drop_cq_4 RESAMPLE EVERY 30m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
show CQS
DROP CQ drop_cq_2
DROP CQ drop_cq_3
show CQS
DROP CQ drop_cq_1
DROP CQ drop_cq_4
show CQS
