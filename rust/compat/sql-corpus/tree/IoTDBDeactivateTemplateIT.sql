CREATE DATABASE root.sg1
CREATE DATABASE root.sg2
CREATE DATABASE root.sg3
CREATE DATABASE root.sg4
CREATE DEVICE TEMPLATE t1 (s1 INT64, s2 DOUBLE)
CREATE DEVICE TEMPLATE t2 (s1 INT64, s2 DOUBLE)
SET DEVICE TEMPLATE t1 TO root.sg1
SET DEVICE TEMPLATE t1 TO root.sg2
SET DEVICE TEMPLATE t2 TO root.sg3
SET DEVICE TEMPLATE t2 TO root.sg4
DEACTIVATE DEVICE TEMPLATE t1 FROM root.sg1.d1
SELECT * FROM root.sg1.*
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg1.d1
SELECT * FROM root.sg1.*
insert into root.sg1.d1(time, s1, s2) values(1, 1, 1)
SELECT * FROM root.sg1.*
DEACTIVATE DEVICE TEMPLATE t1 FROM root.sg1.d1
SELECT * FROM root.sg1.*
SHOW DEVICES root.sg1.*
DEACTIVATE DEVICE TEMPLATE FROM root.sg1.*
SELECT * FROM root.sg1.**
DEACTIVATE DEVICE TEMPLATE FROM root.*.d1
SELECT * FROM root.sg1.**,root.sg2.**
DEACTIVATE DEVICE TEMPLATE FROM root.**, root.sg1.*
SELECT * FROM root.sg1.**,root.sg2.**
DEACTIVATE DEVICE TEMPLATE t1 FROM root.sg1.d1, root.sg2.*
SELECT * FROM root.sg1.*, root.sg2.*
DEACTIVATE DEVICE TEMPLATE t1 FROM root.sg5.d1
CREATE DATABASE root.sg5
SET DEVICE TEMPLATE t1 TO root.sg5
DEACTIVATE DEVICE TEMPLATE t1 FROM root.sg5.d1
DELETE TIMESERIES OF DEVICE TEMPLATE t1 FROM root.sg1.d1
SELECT * FROM root.sg1.*
DEACTIVATE DEVICE TEMPLATE t2 FROM root.sg3.d1
SELECT * FROM root.sg3.*
DEACTIVATE DEVICE TEMPLATE FROM root.**
SELECT * FROM root.sg1.**,root.sg2.**
create database root.db.factory0
create database root.db.factory1
create database root.db.factory2
set device template t1 to root.db.factory0
set device template t1 to root.db.factory1
deactivate device template from root.db.**
