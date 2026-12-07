SET CONFIGURATION "enable_unseq_space_compaction"='false'
FLUSH
FLUSH
select s1 from root.alter.write_and_alter_column_type order by time
select s1 from root.alter.write_and_alter_column_type order by time
FLUSH
select s1 from root.alter.write_and_alter_column_type order by time
select first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type
select avg(s1),sum(s1) from root.alter.write_and_alter_column_type
DELETE TIMESERIES root.alter.write_and_alter_column_type.s1
SET CONFIGURATION "enable_unseq_space_compaction"='false'
SET CONFIGURATION "enable_seq_space_compaction"='false'
FLUSH
FLUSH
DELETE TIMESERIES root.alter.write_and_alter_column_type_write.s1
FLUSH
select * from root.alter.just_alter_column_type order by time
DELETE TIMESERIES root.alter.just_alter_column_type.**
ALTER TIMESERIES root.alter.non_exist.s1 SET DATA TYPE INT64
CREATE TIMESERIES root.alter.d1.int32 WITH DATATYPE=INT32
ALTER TIMESERIES root.alter.d1.nonexistent SET DATA TYPE STRING
CREATE TIMESERIES root.alter.wrong_type.s1 int32
ALTER TIMESERIES root.alter.wrong_type.s1 SET DATA TYPE VECTOR
CREATE TIMESERIES root.alter.alter_and_alter.s1 int32
FLUSH
ALTER TIMESERIES root.alter.alter_and_alter.s1 SET DATA TYPE FLOAT
FLUSH
ALTER TIMESERIES root.alter.alter_and_alter.s1 SET DATA TYPE DOUBLE
FLUSH
select * from root.alter.alter_and_alter order by time
CREATE TIMESERIES root.alter.concurrent_write_and_alter.s1 int32
select count(s1) from root.alter.concurrent_write_and_alter
FLUSH
ALTER TABLE root.alter.concurrent_write_and_alter.s1 SET DATA TYPE DOUBLE
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
select count(s1) from root.alter.load_and_alter
select count(s1) from root.alter.load_and_alter
ALTER TIMESERIES root.alter.load_and_alter.s1 SET DATA TYPE DOUBLE
select count(s1) from root.alter.load_and_alter
set configuration "enable_seq_space_compaction"="false"
set configuration "enable_unseq_space_compaction"="false"
select count(s1) from root.sg1.d1
select count(s1) from root.sg1.d1
select first_value(s1) from root.sg1.d1
select last_value(s1) from root.sg1.d1
DELETE TIMESERIES root.sg1.d1.s1
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
SET CONFIGURATION 'enable_unseq_space_compaction'='false'
FLUSH
show timeseries root.alter.construct_and_alter_column_type.**
DELETE TIMESERIES root.alter.construct_and_alter_column_type.**
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) = 'true' and cast(s2 as TEXT) = 'true' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' and s2 > 2 order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as INT64) >= 1 and cast(s2 as INT64) > 2 order by time
select s1 from root.alter.construct_and_alter_column_type where s1 = true and s2 = true order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= 1 and s2 > 2 order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) = 'true' or cast(s2 as TEXT) = 'false' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' or s2 < 2 order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as INT64) >= 1 or cast(s2 as INT64) < 2 order by time
select s1 from root.alter.construct_and_alter_column_type where s1 = true or s2 = false order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 >= 1 or s2 < 2 order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) = 'false' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 < '1' order by time
select s1 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 = false order by time
select s1 from root.alter.construct_and_alter_column_type where s1 < '1' order by time
select s1 from root.alter.construct_and_alter_column_type where s1 < 1 order by time
select s1 from root.alter.construct_and_alter_column_type where time > 1 order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 = true and s2 = true order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 >= 1 and s2 > 2 order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 = true or s2 = false order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 >= 1 or s2 < 2 order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 < '1' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 = false order by time
select s1, s2 from root.alter.construct_and_alter_column_type where s1 < 1 order by time
select s1, s2 from root.alter.construct_and_alter_column_type where time > 1 order by time
select first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select avg(s1),sum(s1) from root.alter.construct_and_alter_column_type
select count(*) from root.alter.construct_and_alter_column_type where time > 0
select count(*) from root.alter.construct_and_alter_column_type where time > 10000
select first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select avg(s1),sum(s1) from root.alter.construct_and_alter_column_type
select count(*) from root.alter.construct_and_alter_column_type where time > 0
select count(*) from root.alter.construct_and_alter_column_type where time > 10000
select first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write where time <= 512
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write where time <= 512
select avg(s1),sum(s1) from root.alter.write_and_alter_column_type_write where time <= 512
select count(*) from root.alter.write_and_alter_column_type_write where time <= 512
select first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write where time > 512
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write where time > 512
select avg(s1),sum(s1) from root.alter.write_and_alter_column_type_write where time > 512
select count(*) from root.alter.write_and_alter_column_type_write where time > 512
select first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.write_and_alter_column_type_write
select avg(s1),sum(s1) from root.alter.write_and_alter_column_type_write
select count(*) from root.alter.write_and_alter_column_type_write
select first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select min_value(s1),max_value(s1),first_value(s1),last_value(s1) from root.alter.construct_and_alter_column_type
select count(*) from root.alter.construct_and_alter_column_type where time > 0
select count(*) from root.alter.construct_and_alter_column_type where time > 10000
CREATE TIMESERIES root.alter.illegal.s1 blob
ALTER TIMESERIES root.alter.illegal.s1 SET DATA TYPE text
ALTER TIMESERIES root.alter.illegal.s1 SET DATA TYPE star
CREATE DATABASE root.cross_partition
CREATE TIMESERIES root.cross_partition.device1.sensor1 WITH DATATYPE=INT32,ENCODING=RLE
ALTER TIMESERIES root.cross_partition.device1.sensor1 SET DATA TYPE INT64
