CREATE DATABASE test
USE test
CREATE TABLE table1(device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO table1(time,device_id,s1) values(1, 'd1', 1)
CREATE TABLE table2(device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO table2(time,device_id,s1) values(1, 'd1', 1)
GRANT SELECT ON ANY TO USER user1
GRANT SELECT ON DATABASE test TO USER user2
GRANT SELECT ON TABLE table1 TO USER user3
GRANT DROP ON TABLE table2 TO USER user4
GRANT INSERT ON TABLE table2 TO USER user5
GRANT CREATE ON TABLE table2 TO USER user6
GRANT ALTER ON TABLE table2 TO USER user7
GRANT DELETE ON TABLE table2 TO USER user8
select * from table1
show devices from table1
count devices from table1
select * from table1
show devices from table1
count devices from table1
select * from table1
show devices from table1
count devices from table1
select * from table2
show devices from table2
count devices from table2
select * from table2
show devices from table2
count devices from table2
select * from table2
show devices from table2
count devices from table2
select * from table2
show devices from table2
count devices from table2
select * from table2
show devices from table2
count devices from table2
select * from table2
show devices from table2
count devices from table2
select * from test.table2
show devices from test.table2
count devices from test.table2
select table1.time as time, table1.device_id as device_id, table1.s1 as table1_s1, table2.s1 as table2_s1 from table1 inner join table2 on table1.time=table2.time and table1.device_id=table2.device_id
select table1.time as time, table1.device_id as device_id, table1.s1 as table1_s1, table2.s1 as table2_s1 from table1 inner join table2 on table1.time=table2.time and table1.device_id=table2.device_id
select table1.time as time, table1.device_id as device_id, table1.s1 as table1_s1, table2.s1 as table2_s1 from table1 inner join table2 on table1.time=table2.time and table1.device_id=table2.device_id
