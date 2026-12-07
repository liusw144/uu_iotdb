DROP DATABASE IF EXISTS test
CREATE DATABASE IF NOT EXISTS test
SET CONFIGURATION enable_unseq_space_compaction='false'
SET CONFIGURATION enable_seq_space_compaction='false'
FLUSH
FLUSH
select * from write_and_alter_column_type order by time
select time, s1 from write_and_alter_column_type order by time
FLUSH
select time, s1 from write_and_alter_column_type order by time
select min(s1),max(s1),first(s1),last(s1) from write_and_alter_column_type
select avg(s1),sum(s1) from write_and_alter_column_type
DROP TABLE write_and_alter_column_type
SET CONFIGURATION enable_unseq_space_compaction='false'
SET CONFIGURATION enable_seq_space_compaction='false'
FLUSH
FLUSH
DROP TABLE write_and_alter_column_type_write
FLUSH
select * from just_alter_column_type order by time
DROP TABLE just_alter_column_type
ALTER TABLE non_exist ALTER COLUMN s1 SET DATA TYPE INT64
ALTER TABLE IF EXISTS non_exist ALTER COLUMN s1 SET DATA TYPE INT64
CREATE TABLE IF NOT EXISTS non_exist (s1 int32)
ALTER TABLE non_exist ALTER COLUMN s2 SET DATA TYPE INT64
ALTER TABLE non_exist ALTER COLUMN IF EXISTS s2 SET DATA TYPE INT64
CREATE TABLE IF NOT EXISTS wrong_type (s1 int32)
ALTER TABLE wrong_type ALTER COLUMN s1 SET DATA TYPE VECTOR
SET CONFIGURATION enable_unseq_space_compaction='false'
SET CONFIGURATION enable_seq_space_compaction='false'
CREATE TABLE IF NOT EXISTS drop_and_alter (s1 int32)
FLUSH
ALTER TABLE drop_and_alter DROP COLUMN s1
FLUSH
ALTER TABLE drop_and_alter ALTER COLUMN s1 SET DATA TYPE TEXT
FLUSH
select * from drop_and_alter order by time
CREATE TABLE IF NOT EXISTS alter_and_alter (s1 int32)
FLUSH
ALTER TABLE alter_and_alter ALTER COLUMN s1 SET DATA TYPE FLOAT
FLUSH
ALTER TABLE alter_and_alter ALTER COLUMN s1 SET DATA TYPE DOUBLE
FLUSH
select * from alter_and_alter order by time
CREATE TABLE IF NOT EXISTS concurrent_write_and_alter (s1 int32)
select count(s1) from concurrent_write_and_alter
FLUSH
ALTER TABLE concurrent_write_and_alter ALTER COLUMN s1 SET DATA TYPE DOUBLE
SET CONFIGURATION enable_unseq_space_compaction='false'
select count(s1) from load_and_alter
select count(s1) from load_and_alter
ALTER TABLE load_and_alter ALTER COLUMN s1 SET DATA TYPE DOUBLE
select count(s1) from load_and_alter
CREATE ALIGNED TIMESERIES root.db.battery.b0(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b1(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (1, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (2, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (3, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (4, 1, 1)
CREATE TIMESERIES root.db.battery.b2.voltage INT32
CREATE TIMESERIES root.db.battery.b2.current FLOAT
INSERT INTO root.db.battery.b2(time, voltage, current) values (1, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (2, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (3, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (4, 1, 1)
CREATE ALIGNED TIMESERIES root.db.battery.b3(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b4(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b5(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b6(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b7(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b8(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b9(voltage INT32, current FLOAT)
flush
set ttl to root.db.battery.** 200000
set ttl to root.db.battery.b0 50000
set ttl to root.db.battery.b6 50000
CREATE DATABASE test
USE test
CREATE VIEW view1 (battery TAG, voltage INT32 FIELD, current FLOAT FIELD) as root.db.battery.**
select count(*) from view1 where battery = 'b1'
select * from view1
DESC view1
ALTER TABLE view1 ALTER COLUMN current SET DATA TYPE {}
DROP VIEW view1
DELETE TIMESERIES root.db.battery.**
set configuration "enable_seq_space_compaction"="false"
set configuration "enable_unseq_space_compaction"="false"
select count(s1) from root.sg1.d1
select count(s1) from root.sg1.d1
select first_value(s1) from root.sg1.d1
select last_value(s1) from root.sg1.d1
DELETE TIMESERIES root.sg1.d1.s1
SET CONFIGURATION enable_unseq_space_compaction='false'
FLUSH
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
DROP TABLE construct_and_alter_column_type
SET CONFIGURATION enable_unseq_space_compaction='false'
FLUSH
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
DROP TABLE construct_and_alter_column_type
SET CONFIGURATION enable_unseq_space_compaction='false'
FLUSH
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
DROP TABLE construct_and_alter_column_type
select time, s1 from construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) = 'true' and cast(s2 as TEXT) = 'true' order by time
select time, s1 from construct_and_alter_column_type where s1 >= '1' and s2 > 2 order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as INT64) >= 1 and cast(s2 as INT64) > 2 order by time
select time, s1 from construct_and_alter_column_type where s1 = true and s2 = true order by time
select time, s1 from construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select time, s1 from construct_and_alter_column_type where s1 >= 1 and s2 > 2 order by time
select time, s1 from construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) = 'true' or cast(s2 as TEXT) = 'false' order by time
select time, s1 from construct_and_alter_column_type where s1 >= '1' or s2 < 2 order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as INT64) >= 1 or cast(s2 as INT64) < 2 order by time
select time, s1 from construct_and_alter_column_type where s1 = true or s2 = false order by time
select time, s1 from construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select time, s1 from construct_and_alter_column_type where s1 >= 1 or s2 < 2 order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) = 'false' order by time
select time, s1 from construct_and_alter_column_type where s1 < '1' order by time
select time, s1 from construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select time, s1 from construct_and_alter_column_type where s1 = false order by time
select time, s1 from construct_and_alter_column_type where s1 < '1' order by time
select time, s1 from construct_and_alter_column_type where s1 < 1 order by time
select time, s1 from construct_and_alter_column_type where time > 1 order by time
select s1, s2 from construct_and_alter_column_type where s1 >= '1' and s2 > '2' order by time
select s1, s2 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' and cast(s2 as TEXT) > '2' order by time
select s1, s2 from construct_and_alter_column_type where s1 = true and s2 = true order by time
select s1, s2 from construct_and_alter_column_type where s1 >= 1 and s2 > 2 order by time
select s1, s2 from construct_and_alter_column_type where s1 >= '1' or s2 < '2' order by time
select s1, s2 from construct_and_alter_column_type where cast(s1 as TEXT) >= '1' or cast(s2 as TEXT) < '2' order by time
select s1, s2 from construct_and_alter_column_type where s1 = true or s2 = false order by time
select s1, s2 from construct_and_alter_column_type where s1 >= 1 or s2 < 2 order by time
select s1, s2 from construct_and_alter_column_type where s1 < '1' order by time
select s1, s2 from construct_and_alter_column_type where cast(s1 as TEXT) < '1' order by time
select s1, s2 from construct_and_alter_column_type where s1 = false order by time
select s1, s2 from construct_and_alter_column_type where s1 < 1 order by time
select s1, s2 from construct_and_alter_column_type where time > 1 order by time
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
select avg(s1),sum(s1) from construct_and_alter_column_type
select count(*) from construct_and_alter_column_type where time > 0
select count(*) from construct_and_alter_column_type where time > 10000
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
select avg(s1),sum(s1) from construct_and_alter_column_type
select count(*) from construct_and_alter_column_type where time > 0
select count(*) from construct_and_alter_column_type where time > 10000
select min(s1),max(s1),first(s1),last(s1) from write_and_alter_column_type_write where time <= 512
select avg(s1),sum(s1) from write_and_alter_column_type_write where time <= 512
select count(*) from write_and_alter_column_type_write where time <= 512
select min(s1),max(s1),first(s1),last(s1) from write_and_alter_column_type_write where time > 512
select avg(s1),sum(s1) from write_and_alter_column_type_write where time > 512
select count(*) from write_and_alter_column_type_write where time > 512
select min(s1),max(s1),first(s1),last(s1) from write_and_alter_column_type_write
select avg(s1),sum(s1) from write_and_alter_column_type_write
select count(*) from write_and_alter_column_type_write
select min(s1),max(s1),first(s1),last(s1) from construct_and_alter_column_type
select count(*) from construct_and_alter_column_type where time > 0
select count(*) from construct_and_alter_column_type where time > 10000
