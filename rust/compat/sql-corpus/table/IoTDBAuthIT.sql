CREATE USER tempuser 'temppw123456'
CREATE DATABASE root.a
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.a(timestamp, b) VALUES (100, 100)
GRANT WRITE_SCHEMA ON root.a TO USER tempuser
LIST PRIVILEGES OF USER root
LIST USER
LIST PRIVILEGES OF USER tempuser
GRANT ALL ON root.** TO USER tempuser
CREATE DATABASE root.a
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.a(timestamp, b) VALUES (100, 100)
SELECT * from root.a
GRANT WRITE_SCHEMA ON root.** TO USER tempuser WITH GRANT OPTION
GRANT READ_SCHEMA ON root.** TO USER tempuser WITH GRANT OPTION
GRANT WRITE_SCHEMA ON root.t1 TO USER tempuser
GRANT READ_SCHEMA ON root.t1.t2 TO USER tempuser WITH GRANT OPTION
REVOKE WRITE_SCHEMA ON root.t1 FROM USER tempuser
REVOKE WRITE_SCHEMA ON root.** FROM USER tempuser
GRANT READ_DATA root.t1 to USER tempuser
REVOKE ALL on root.** FROM USER tempuser
GRANT ALL ON root.** TO USER tempuser
REVOKE ALL ON root.** FROM USER tempuser
CREATE DATABASE root.b
GRANT WRITE, SYSTEM on root.** TO USER tempuser
CREATE DATABASE root.c
CREATE TIMESERIES root.c.d WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.c(timestamp, d) VALUES (100, 100)
SELECT * from root.c
REVOKE WRITE, SYSTEM on root.** FROM USER tempuser
GRANT READ on root.** TO USER tempuser
SELECT * from root.c
REVOKE READ on root.** FROM USER tempuser
CREATE DATABASE root.b
CREATE TIMESERIES root.b.b WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.b(timestamp, b) VALUES (100, 100)
SELECT * from root.a
GRANT USER tempuser PRIVILEGES WRITE_SCHEMA ON root.a
GRANT ALL ON root.** TO USER tempuser WITH GRANT OPTION
CREATE USER testuser 'password123456'
GRANT ALL ON root.** TO USER testuser WITH GRANT OPTION
LIST PRIVILEGES OF USER testuser
CREATE USER sgtest 'sgtest123456'
CREATE DATABASE root.sgtest
GRANT SYSTEM ON root.** TO USER sgtest
CREATE DATABASE root.sgtest
DELETE DATABASE root.sgtest
CREATE USER tempuser 'temppw 123456'
CREATE USER tempuser 'te'
CREATE USER tempuser 'temppw123456'
ALTER USER tempuser SET PASSWORD 'newpw1234567'
CREATE USER tempuser 'temppw123456'
GRANT WRITE_SCHEMA on root.a TO USER 'not a user'
GRANT NOT_A_PRIVILEGE on root.a TO USER tempuser
GRANT SECURITY on root.** TO USER tempuser
GRANT WRITE_SCHEMA on a.b TO USER tempuser
GRANT WRITE_SCHEMA on root.a.b TO USER root
REVOKE SECURITY on root.** FROM USER tempuser
REVOKE SECURITY on root.** FROM USER tempuser1
REVOKE WRITE_SCHEMA on a.b FROM USER tempuser
REVOKE WRITE_SCHEMA on root.a.b FROM USER root
REVOKE WRITE_SCHEMA on root.a.b FROM USER tempuser
GRANT WRITE_SCHEMA on root.a.b TO USER tempuser
GRANT WRITE_SCHEMA ON root.** TO USER tempuser WITH GRANT OPTION
GRANT WRITE_SCHEMA on root.** TO USER tempuser
REVOKE WRITE_SCHEMA on root.** FROM USER tempuser
CREATE USER tempuser 'temppw123456'
CREATE DATABASE root.a
GRANT SYSTEM,WRITE_SCHEMA ON root.** TO USER tempuser
CREATE DATABASE root.a
GRANT WRITE_SCHEMA ON root.a.b TO USER tempuser
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE DATABASE root.b
GRANT SYSTEM,WRITE_SCHEMA ON root.** TO USER tempuser
REVOKE SYSTEM,WRITE_SCHEMA ON root.** FROM USER tempuser
CREATE TIMESERIES root.b.a WITH DATATYPE=INT32,ENCODING=PLAIN
REVOKE WRITE_SCHEMA ON root.a.b FROM USER tempuser
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE USER tempuser 'temppw123456'
GRANT READ_DATA ON root.sg.aligned_template.temperature TO USER tempuser
CREATE DATABASE root.sg
create device template t1 aligned (temperature FLOAT encoding=Gorilla, status BOOLEAN encoding=PLAIN)
set device template t1 to root.sg.aligned_template
create timeseries using device template on root.sg.aligned_template
insert into root.sg.aligned_template(time,temperature,status) values(1,20,false),(2,22.1,true),(3,18,false)
SELECT * from root.sg.aligned_template
SELECT * from root.sg.aligned_template
CREATE USER tempuser 'temppw123456'
GRANT SYSTEM ON root.** TO USER tempuser
CREATE DATABASE root.a
GRANT WRITE_SCHEMA ON root.a.b TO USER tempuser
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.a(timestamp, b) VALUES (1,100)
GRANT WRITE_DATA on root.a.** TO USER tempuser
INSERT INTO root.a(timestamp, b) VALUES (1,100)
REVOKE WRITE_DATA on root.a.** FROM USER tempuser
INSERT INTO root.a(timestamp, b) VALUES (1,100)
SELECT * from root.a
GRANT READ_DATA on root.** TO USER tempuser
SELECT * from root.a
SELECT LAST b from root.a
REVOKE READ_DATA on root.** FROM USER tempuser
SELECT * from root.a
CREATE USER tempuser 'temppw123456'
CREATE ROLE admin
CREATE ROLE admin
GRANT SYSTEM,WRITE_SCHEMA,WRITE_DATA on root.** TO ROLE admin
GRANT ROLE admin TO tempuser
CREATE ROLE admin_temp
LIST PRIVILEGES OF ROLE admin
LIST PRIVILEGS OF ROLE admin_temp
CREATE DATABASE root.a
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.a.c WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.a(timestamp,b,c) VALUES (1,100,1000)
SELECT * FROM root.a
REVOKE SYSTEM,WRITE_SCHEMA on root.** FROM ROLE admin
GRANT READ_DATA on root.** TO USER tempuser
REVOKE ROLE admin FROM tempuser
SELECT * FROM root.**
CREATE TIMESERIES root.a.b WITH DATATYPE=INT32,ENCODING=PLAIN
LIST USER
LIST USER
LIST USER
LIST ROLE
LIST ROLE
LIST ROLE
CREATE USER user1 'password123456'
CREATE USER user2 'password123456'
CREATE ROLE role1
CREATE ROLE role2
GRANT ROLE role1 TO user1
GRANT ROLE role1 TO user2
GRANT ROLE role2 TO user2
GRANT SECURITY ON root.** TO USER user1
LIST ROLE OF USER user1
LIST ROLE OF USER user2
LIST USER OF ROLE role1
LIST ROLE OF USER user1
LIST USER OF ROLE user1
LIST ROLE OF USER user2
CREATE USER user1 'password123456'
GRANT READ_SCHEMA ON root.a.b TO USER user1
CREATE ROLE role1
GRANT READ_SCHEMA,WRITE_DATA ON root.a.b.c TO ROLE role1
GRANT READ_SCHEMA,WRITE_DATA ON root.d.b.c TO ROLE role1 WITH GRANT OPTION
GRANT ROLE role1 TO user1
LIST PRIVILEGES OF USER user1
REVOKE ROLE role1 from user1
LIST PRIVILEGES OF USER user1
LIST PRIVILEGES OF USER root
CREATE ROLE role1
LIST PRIVILEGES OF ROLE role1
GRANT READ_SCHEMA,WRITE_DATA ON root.a.b.c TO ROLE role1
GRANT READ_SCHEMA,WRITE_DATA ON root.d.b.c TO ROLE role1 WITH GRANT OPTION
LIST PRIVILEGES OF ROLE role1
REVOKE READ_SCHEMA,WRITE_DATA ON root.a.b.c FROM ROLE role1
LIST PRIVILEGES OF ROLE role1
CREATE USER chenduxiu 'orange123456'
CREATE ROLE xijing
CREATE ROLE dalao
CREATE ROLE shenshi
CREATE ROLE zhazha
CREATE ROLE hakase
GRANT ROLE xijing TO chenduxiu
GRANT ROLE dalao TO chenduxiu
GRANT ROLE shenshi TO chenduxiu
GRANT ROLE zhazha TO chenduxiu
GRANT ROLE hakase TO chenduxiu
LIST ROLE OF USER chenduxiu
REVOKE ROLE dalao FROM chenduxiu
REVOKE ROLE hakase FROM chenduxiu
LIST ROLE OF USER chenduxiu
CREATE ROLE dalao
CREATE ROLE zhazha
CREATE USER RiverSky 'a2333333123456'
GRANT ROLE zhazha TO RiverSky
LIST USER OF ROLE dalao
LIST USER OF ROLE zhazha
REVOKE ROLE zhazha from RiverSky
LIST USER OF ROLE zhazha
CREATE USER tempuser 'temppw123456'
LIST USER
GRANT SECURITY on root.** TO USER tempuser
LIST USER
CREATE USER tempuser 'temppw123456'
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT64
CREATE TIMESERIES root.sg2.d1.s1 WITH DATATYPE=INT64
CREATE USER tempuser 'temppw123456'
GRANT WRITE_DATA on root.sg1.** TO USER tempuser
GRANT WRITE_SCHEMA on root.sg1.** TO USER tempuser
GRANT SYSTEM on root.** TO USER tempuser
insert into root.sg1.d1(timestamp,s1) values (1,1)
insert into root.sg1.d1(timestamp,s2) values (3,1)
insert into root.sg2.d1(timestamp,s1) values (2,1)
insert into root.sg2.d1(timestamp,s1) values (4,1)
select * from root.sg1.**
CREATE USER a_application 'a_application123456'
CREATE ROLE application_role
GRANT READ_DATA ON root.test.** TO ROLE application_role
GRANT ROLE application_role TO a_application
INSERT INTO root.test(time, s1, s2, s3) VALUES(1, 2, 3, 4)
SELECT s1, s1, s1 - s3, s2 * sin(s1), s1 + 1 / 2 * sin(s1), sin(s1), sin(s1) FROM root.test
CREATE USER user01 'pass1234123456'
CREATE USER user02 'pass1234123456'
CREATE ROLE manager
GRANT SECURITY on root.** TO USER user01
GRANT role manager to `root`
grant role manager to user02
CREATE USER user1 'password123456'
CREATE USER user2 'password123456'
CREATE USER user3 'password123456'
CREATE USER user4 'password123456'
CREATE USER user5 'password123456'
CREATE ROLE testRole
GRANT system ON root.** TO ROLE testRole WITH GRANT OPTION
GRANT READ_DATA ON root.t1.** TO ROLE testRole
GRANT READ_SCHEMA ON root.t3.t2.** TO ROLE testRole WITH GRANT OPTION
LIST PRIVILEGES OF USER user1
LIST PRIVILEGES OF USER user2
LIST PRIVILEGES OF USER user1
LIST PRIVILEGES OF USER user1
GRANT SECURITY ON root.** TO USER user3
LIST PRIVILEGES OF USER user3
REVOKE SECURITY ON root.** FROM USER user1
LIST PRIVILEGES OF USER user1
GRANT ROLE testRole TO user3
REVOKE SECURITY ON root.** FROM USER user3
GRANT READ_DATA ON root.t1.** TO USER user1
GRANT READ_SCHEMA ON root.t3.t2.t3 TO USER user1
GRANT READ_DATA ON root.t1.t2.t3 TO USER user1
GRANT SYSTEM ON root.** TO USER user4
GRANT SYSTEM ON root.** TO USER user5
GRANT SYSTEM ON root.** TO USER user5
CREATE USER user1 'password123456'
CREATE USER user2 'password123456'
LIST PRIVILEGES OF USER user2
REVOKE ALL ON root.** from USER user1
LIST PRIVILEGES OF USER user1
GRANT READ,WRITE on root.t1.** TO USER user1
REVOKE WRITE on root.** FROM USER user1
LIST PRIVILEGES OF USER user1
CREATE USER user1 'password123456'
GRANT READ_DATA ON root.sg.d1.** TO USER user1 with grant option
GRANT READ_DATA ON root.sg.aligned_template.temperature TO USER user1
CREATE DATABASE root.sg
create device template t1 aligned (temperature FLOAT encoding=Gorilla, status BOOLEAN encoding=PLAIN)
set device template t1 to root.sg.aligned_template
insert into root.sg.d1(time,s1,s2) values(1,1,1)
insert into root.sg.d2(time,s1,s2) values(1,1,1)
insert into root.sg.aligned_template(time,temperature,status) values(1,20,true)
select * from root.sg.**
select * from root.**
CREATE USER tempuser 'temppw123456'
CREATE DATABASE root.a
create schema template t1 aligned (s_name TEXT)
GRANT SYSTEM ON root.** TO USER tempuser
GRANT WRITE_DATA ON root.a.** TO USER tempuser
set schema template t1 to root.a
INSERT INTO root.a.d1(timestamp, s_name, s_value) VALUES (1,'IoTDB', 2)
GRANT WRITE_SCHEMA ON root.a.d1.** TO USER tempuser
INSERT INTO root.a.d1(timestamp, s_name, s_value) VALUES (1,'IoTDB', 2)
REVOKE SYSTEM ON root.** FROM USER tempuser
INSERT INTO root.a.d1(timestamp, s_name, s_value, s_value_2) VALUES (1,'IoTDB', 2, 2)
create role head
create user head 'password123456'
create role tail
create user tail 'password123456'
show ainodes
show confignodes
show datanodes
show cluster
show clusterid
show regions
show data regionid where database=root.**
show timeslotid where database=root.test
count timeslotid where database=root.test
show data seriesslotid where database=root.test
CREATE USER Jack 'temppw123456'
GRANT SYSTEM ON root.** TO USER Jack
show ainodes
show confignodes
show datanodes
show cluster
show clusterid
show regions
CREATE USER Jack 'temppw123456'
show current_user
SHOW AVAILABLE URLS
SET CONFIGURATION 'enforce_strong_password'='true'
create user userA 'NO_LOWER_CASE_123'
alter user root set password 'NO_LOWER_CASE_123'
create user userA 'no_upper_case_123'
alter user root set password 'no_upper_case_123'
create user userA 'noooooo_DIGIT'
alter user root set password 'noooooo_DIGIT'
create user userA 'noSpecial123'
alter user root set password 'noSpecial123'
create user userA '1234567891011'
alter user root set password '1234567891011'
create user userA123456789 'userA123456789'
alter user root set password 'root'
create user userA 'strongPassword#1234'
SET CONFIGURATION 'enforce_strong_password'='false'
create user userB '123412345678'
alter user root set password 'root12345678'
ALTER USER root SET PASSWORD 'newPassword666888'
ALTER USER root SET PASSWORD 'rootHasANewPassword123'
CREATE USER security_user 'abcdef123456'
CREATE USER common_user 'abcdef123456'
GRANT SYSTEM ON root.** TO USER common_user
REVOKE SYSTEM ON root.** FROM USER common_user
LIST PRIVILEGES OF USER common_user
CREATE USER common_user2 'abcdef123456'
CREATE ROLE common_role
GRANT SYSTEM ON root.** TO ROLE common_role
REVOKE SYSTEM ON root.** FROM ROLE common_role
GRANT ROLE common_role TO common_user
REVOKE ROLE common_role FROM common_user
DROP USER common_user2
DROP ROLE common_role
GRANT SECURITY ON root.** TO USER security_user
GRANT SYSTEM ON root.** TO USER common_user
REVOKE SYSTEM ON root.** FROM USER common_user
LIST PRIVILEGES OF USER common_user
CREATE USER common_user2 'abcdef123456'
CREATE ROLE common_role
GRANT SYSTEM ON root.** TO ROLE common_role
REVOKE SYSTEM ON root.** FROM ROLE common_role
GRANT ROLE common_role TO common_user
REVOKE ROLE common_role FROM common_user
DROP USER common_user2
DROP ROLE common_role
grant read_data on root.__audit to user user2
revoke read_data on root.__audit from user user2
grant read_data on root.__audit to role role1
revoke read_data on root.__audit from role role1
CREATE USER __badx 'password123456'
CREATE USER gooduser 'password123456'
ALTER USER gooduser RENAME TO __badx
DROP USER gooduser
