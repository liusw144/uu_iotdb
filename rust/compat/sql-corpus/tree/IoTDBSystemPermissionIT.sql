create database root.test1
create database root.test2
drop database root.test1
create database root.test2
drop database root.test1, root.test2
drop trigger testTrigger
show triggers
drop trigger testTrigger
show triggers
create function counter as 'org.apache.iotdb.db.query.udf.example.Counter'
drop function counter
show functions
create function counter as 'org.apache.iotdb.db.query.udf.example.Counter'
drop function counter
show functions
CREATE CQ testCQ RESAMPLE RANGE 30m, 0m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
drop CQ testCQ
show CQs
CREATE CQ testCQ RESAMPLE RANGE 30m, 0m TIMEOUT POLICY DISCARD BEGIN SELECT count(s1) INTO root.sg_count.d(count_s1) FROM root.sg.d GROUP BY(10m) END
drop CQ testCQ
show CQs
show queries
show version
kill query '20250918_015728_00003_1'
show variables
flush
clear cache
set system to readonly
set system to running
set configuration 'enable_seq_space_compaction'='true'
start repair data
stop repair data
flush
clear cache
clear auth cache
set system to readonly
set system to running
set configuration 'enable_seq_space_compaction'='true'
start repair data
stop repair data
show queries
show confignodes
show datanodes
show ainodes
show regions
show cluster
show cluster details
load configuration
show confignodes
show datanodes
show ainodes
show regions
show cluster
show cluster details
load configuration
