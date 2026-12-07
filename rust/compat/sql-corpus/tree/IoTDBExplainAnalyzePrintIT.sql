insert into root.test.device_0(s1, s2, s3, s4, s5, s6, s7, s8, s9, s10) values(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
insert into root.test.device_1(s11) values(11)
explain analyze select * from root.test.device_0
explain analyze output should contain DownStreamPlanNodeId in IdentitySinkOperator
explain analyze select * from root.test.device_0, root.test.device_1
explain analyze output should contain size_in_bytes
