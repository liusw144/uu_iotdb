SHOW TIMESERIES root.sg1.**
DELETE DATABASE root.sg1
SHOW TIMESERIES root.sg1.**
DELETE DATABASE root.sg1
create timeseries root.sg1.d1.`a INT32
create timeseries root.sg1.d1.[a INT32
create timeseries root.sg1.d1.a! INT32
create timeseries root.sg1.d1.111 INT32
create timeseries root.sg1.d1.012 INT32
create timeseries root.sg1.d1.`a`` INT32
create timeseries root.sg1.d1.``a` INT32
create timeseries root.sg1.d1.root INT32
create timeseries root.sg1.d1.time INT32
create timeseries root.sg1.d1.timestamp INT32
DELETE DATABASE root.sg1
DELETE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.`1` INT32
CREATE TIMESERIES root.sg1.d1.`a.b` INT32
CREATE TIMESERIES root.sg1.d1.`a.``b` INT32
CREATE TIMESERIES root.sg1.d1.text TEXT
SELECT `1` + 1 FROM root.sg1.d1
SELECT (`1`*`1`)+1-`a.b` FROM root.sg1.d1 where `1` > 1
SELECT (`1`*`1`)+1-`a.b` FROM root.sg1.d1
SELECT (`1`*`1`)+1-`a.b` FROM root.sg1.d1 where `1`>0
SELECT avg(`1`)+1 FROM root.sg1.d1
SELECT count(`1`)+1 FROM root.sg1.d1 where `1`>1
SELECT sin(`1`) + 1 FROM root.sg1.d1
SELECT sin(`1`) + 1 FROM root.sg1.d1 where `1`>1
SELECT text FROM root.sg1.d1 where text = ''
SELECT text FROM root.sg1.d1 where text = '' or text = 'asdf'
SELECT text FROM root.sg1.d1 where text = '\'
SELECT text FROM root.sg1.d1 where text = '\' and text = 'asdf'
DELETE DATABASE root.sg1
show functions
create function udf` as 'org.apache.iotdb.db.query.udf.example.Adder'
create function ``udf` as 'org.apache.iotdb.db.query.udf.example.Adder'
create function 111 as 'org.apache.iotdb.db.query.udf.example.Adder'
create function 'udf' as 'org.apache.iotdb.db.query.udf.example.Adder'
create function "udf" as 'org.apache.iotdb.db.query.udf.example.Adder'
list user
create user `abcd`` 'pwd123123456'
create user `abcd 'pwd123123456'
create user 12345 'pwd123123456'
create user a.b.c 'pwd123123456'
create user a!@bc 'pwd123123456'
list role
create role `abcd``
create role `abcd
create role 123456
create role a.b.c
CREATE PIPESINK test` AS IoTDB (`ip` = '127.0.0.1')
CREATE PIPESINK ``test` AS IoTDB (`ip` = '127.0.0.1')
CREATE PIPESINK test.1 AS IoTDB (`ip` = '127.0.0.1')
CREATE PIPESINK 12345 AS IoTDB (`ip` = '127.0.0.1')
CREATE PIPESINK a!@cb AS IoTDB (`ip` = '127.0.0.1')
SHOW DEVICE TEMPLATES
create device template `a`` (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
create device template 111 (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
create device template `a (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
create device template 'a' (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
create device template "a" (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
CREATE TIMESERIES root.sg.device_123.s1 INT32
SHOW DEVICES root.sg.device_123
SHOW DEVICES root.sg.device_*
SHOW DEVICES root.sg.*_123
SHOW DEVICES root.sg.*123
SHOW DEVICES root.sg.*_12*
SHOW DEVICES root.sg.*12*
SHOW DEVICES root.sg.*e*
DELETE DATABASE root.sg
