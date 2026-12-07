SHOW DATABASES root.__audit
DESC __audit.audit_log
CREATE DATABASE test
USE test
SHOW DATABASES
ALTER DATABASE test SET PROPERTIES TTL='INF'
CREATE TABLE table1(t1 STRING TAG, a1 STRING ATTRIBUTE, s1 STRING FIELD)
SHOW TABLES
DESC table1
ALTER TABLE table1 set properties TTL='INF'
CREATE USER user1 'IoTDB@2025abc'
CREATE USER user2 'IoTDB@2025abc'
CREATE ROLE role1
GRANT SELECT,ALTER,INSERT,DELETE ON TEST.TABLE1 TO USER user1
GRANT SELECT ON ANY TO ROLE role1
GRANT ROLE role1 TO user2
list user
list role
LIST PRIVILEGES OF USER user1
USE test
INSERT INTO table1(time, t1, a1, s1) values(1, 't1', 'a1', 's1')
SELECT * FROM table1
UPDATE table1 SET a1 = t1
DELETE FROM table1
LIST PRIVILEGES OF USER user2
LIST PRIVILEGES OF ROLE role1
list user
list role
USE test
INSERT INTO table1(time, t1, a1, s1) values(1, 't1', 'a1', 's1')
SELECT * FROM table1
UPDATE table1 SET a1 = t1
DELETE FROM table1
USE test
DROP TABLE table1
DROP DATABASE IF EXISTS test
REVOKE SELECT,ALTER,INSERT,DELETE ON TEST.TABLE1 FROM USER user1
REVOKE SELECT ON ANY FROM ROLE role1
DROP USER user1
DROP USER user2
DROP ROLE role1
SHOW DATABASES root.__audit
DESC __audit.audit_log
CREATE DATABASE test
USE test
USE test
SHOW DATABASES
SHOW DATABASES
SHOW DATABASES
ALTER DATABASE test SET PROPERTIES TTL='INF'
CREATE TABLE table1(t1 STRING TAG, a1 STRING ATTRIBUTE, s1 STRING FIELD)
SHOW TABLES
DESC table1
CREATE ROLE role1
GRANT SELECT,ALTER,INSERT,DELETE ON TEST.TABLE1 TO USER user1
GRANT SELECT ON ANY TO ROLE role1
GRANT ROLE role1 TO user2
list user
list role
LIST PRIVILEGES OF USER user1
USE test
USE test
INSERT INTO table1(time, t1, a1, s1) values(...)
SELECT * FROM table1
UPDATE table1 SET a1 = t1
DELETE FROM table1
LIST PRIVILEGES OF USER user2
LIST PRIVILEGES OF ROLE role1
list user
list role
USE test
USE test
INSERT INTO table1(time, t1, a1, s1) values(...)
SELECT * FROM table1
UPDATE table1 SET a1 = t1
DELETE FROM table1
USE test
USE test
DROP TABLE table1
DROP DATABASE IF EXISTS test
REVOKE SELECT,ALTER,INSERT,DELETE ON TEST.TABLE1 FROM USER user1
REVOKE SELECT ON ANY FROM ROLE role1
DROP USER user1
DROP USER user2
DROP ROLE role1
SELECT * FROM __audit.audit_log ORDER BY TIME
SELECT * FROM __audit.audit_log ORDER BY TIME
CREATE DATABASE root.test
show databases
COUNT databases
set ttl to root.test.** INF
create timeseries root.test.d1.s1 with datatype=BOOLEAN
create timeseries root.test.d1.s2 with datatype=INT64
create timeseries root.test.d1.s3 with datatype=TEXT
CREATE ALIGNED TIMESERIES root.test.d2(s1 BOOLEAN, s2 INT64, s3 TEXT)
show timeseries
COUNT TIMESERIES root.test
ALTER timeseries root.test.d1.s1 ADD TAGS tag3=v3, tag4=v4
ALTER timeseries root.test.d2.s1 ADD TAGS tag3=v3, tag4=v4
CREATE USER user1 'IoTDB@2025abc'
CREATE USER user2 'IoTDB@2025abc'
CREATE ROLE role1
GRANT READ_DATA, WRITE_DATA ON root.test.** TO USER user1
GRANT READ ON root.test.** TO ROLE role1
GRANT ROLE role1 TO user2
list user
list role
LIST PRIVILEGES OF USER user1
insert into root.test.d1(timestamp,s1,s2,s3) values(1,true,1,'1')
insert into root.test.d2(timestamp,s1,s2,s3) aligned values(1,true,1,'1')
select * from root.test.d1 order by time
select * from root.test.d2 order by time
delete from root.test.d1.s3
delete from root.test.d2.s3
LIST PRIVILEGES OF USER user2
LIST PRIVILEGES OF ROLE role1
list user
list role
insert into root.test.d1(timestamp,s1,s2,s3) values(1,true,1,'1')
insert into root.test.d2(timestamp,s1,s2,s3) aligned values(1,true,1,'1')
select * from root.test.d1 order by time
select * from root.test.d2 order by time
delete from root.test.d1.s3
delete from root.test.d2.s3
delete timeseries root.test.d1.s3
drop timeseries root.test.d1.*
REVOKE READ_DATA, WRITE_DATA ON root.test.** FROM USER user1
REVOKE READ ON root.test.** FROM ROLE role1
DROP USER user1
DROP USER user2
DROP ROLE role1
DELETE DATABASE root.test
SHOW DATABASES root.__audit
DESC __audit.audit_log
CREATE DATABASE root.test
show databases
COUNT databases
set ttl to root.test.** INF
create timeseries root.test.d1.s1 with datatype=BOOLEAN
create timeseries root.test.d1.s2 with datatype=INT64
create timeseries root.test.d1.s3 with datatype=TEXT
CREATE ALIGNED TIMESERIES root.test.d2(s1 BOOLEAN, s2 INT64, s3 TEXT)
show timeseries
COUNT TIMESERIES root.test
ALTER timeseries root.test.d1.s1 ADD TAGS tag3=v3, tag4=v4
ALTER timeseries root.test.d2.s1 ADD TAGS tag3=v3, tag4=v4
CREATE ROLE role1
GRANT READ_DATA, WRITE_DATA ON root.test.** TO USER user1
GRANT READ ON root.test.** TO ROLE role1
GRANT ROLE role1 TO user2
list user
list role
LIST PRIVILEGES OF USER user1
insert into root.test.d1(timestamp,s1,s2,s3) values(...)
insert into root.test.d2(timestamp,s1,s2,s3) aligned values(...)
select * from root.test.d1 order by time
select * from root.test.d1 order by time
select * from root.test.d2 order by time
select * from root.test.d2 order by time
delete from root.test.d1.s3
delete from root.test.d2.s3
LIST PRIVILEGES OF USER user2
LIST PRIVILEGES OF ROLE role1
list user
list user
list role
list role
insert into root.test.d1(timestamp,s1,s2,s3) values(...)
insert into root.test.d2(timestamp,s1,s2,s3) aligned values(...)
select * from root.test.d1 order by time
select * from root.test.d1 order by time
select * from root.test.d2 order by time
select * from root.test.d2 order by time
delete from root.test.d1.s3
delete from root.test.d2.s3
delete timeseries root.test.d1.s3
drop timeseries root.test.d1.*
REVOKE READ_DATA, WRITE_DATA ON root.test.** FROM USER user1
REVOKE READ ON root.test.** FROM ROLE role1
DROP USER user1
DROP USER user2
DROP ROLE role1
DELETE DATABASE root.test
SELECT * FROM root.__audit.log.** ORDER BY TIME ALIGN BY DEVICE
SELECT * FROM root.__audit.log.** ORDER BY TIME ALIGN BY DEVICE
