CREATE DATABASE test
USE test
CREATE TABLE vehicle (device_id string tag, s1 INT32 field, s2 INT64 field, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD)
insert into vehicle(time, device_id, s1, s2, s3, s4, s5) values (1, 'd0', 1, 1, 1.1, 1.1, true)
insert into vehicle(time, device_id, s1, s2, s3, s4, s5) values (2, 'd0', null, 2, 2.2, 2.2, true)
insert into vehicle(time, device_id, s1, s2, s3, s4, s5) values (3, 'd0', 3, 3, null, null, false)
insert into vehicle(time, device_id, s5) values (5, 'd0', true)
CREATE FUNCTION contain_null as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
CREATE FUNCTION all_sum as 'org.apache.iotdb.db.query.udf.example.relational.AllSum'
CREATE TABLE t2 (device_id string tag, s1 DATE field)
insert into t2(time, device_id, s1) values (1, 'd0', '2024-02-28')
insert into t2(time, device_id, s1) values (2, 'd0', '2024-02-29')
insert into t2(time, device_id, s1) values (3, 'd0', '2024-03-01')
CREATE FUNCTION date_plus as 'org.apache.iotdb.db.query.udf.example.relational.DatePlus'
USE test
select contain_null() from vehicle
select all_sum(s1,s2,s3,s4,s5) from vehicle
USE test
select time, contain_null(s1,s2,s3,s4,s5) as contain_null, contain_null(s1) as s1_null from vehicle
USE test
select time, all_sum(s1) as s1, all_sum(s2) as s2, all_sum(s3) as s3, all_sum(s4) as s4, all_sum(s1,s2) as s12, all_sum(s1,s2,s3) as s123, all_sum(s1,s2,s3,s4) as s1234, all_sum(s2,s3) as s23 from vehicle
USE test
select date_plus(s1, 1) from t2
select date_plus(s1, 2) from t2
CREATE FUNCTION test as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull' USING URI 'https://alioss.timecho.com/upload/library-udf.jar'
