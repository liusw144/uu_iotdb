create database root.test1
DELETE DATABASE root.sg1
DELETE DATABASE root.sg2
DROP DEVICE TEMPLATE t1
REVOKE ALL ON root.** FROM USER test
create device template t1 (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
drop device template t1
alter device template t1 add (speed FLOAT encoding=RLE, FLOAT TEXT encoding=PLAIN compression=SNAPPY)
show device templates
show nodes in device template t1
set device template t1 to root.sg1
unset device template t1 from root.sg1
show paths set device template t1
create device template t1 (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
create database root.sg1
set device template t1 to root.sg1.d1
create timeseries using device template on root.sg1.d1
create timeseries using device template on root.sg1.d1
insert into root.sg1.d1(time, s1) values(1,1)
insert into root.sg1.d1(time, temperature) values(1,1)
insert into root.sg1.d1(time, s1) values(1,1)
insert into root.sg1.d1(time, s1) values(1,1)
create database root.sg2
set device template t1 to root.sg2.d1
show paths using device template t1
deactivate device template t1 from root.sg1.d1
deactivate device template t1 from root.sg1.d1
