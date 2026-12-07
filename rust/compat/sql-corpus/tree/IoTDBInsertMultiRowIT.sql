CREATE DATABASE root.t1
CREATE TIMESERIES root.t1.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.t1.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=RLE
insert into root.aligned_auto_create.d1 (time, s1, s2) aligned values (0, null, 15.2)
insert into root.t1.wf01.wt01(timestamp, status) values (1, true)
insert into root.t1.wf01.wt01(timestamp, status) values (2, true),(3, false)
insert into root.t1.wf01.wt01(timestamp, status) values (4, true),(5, true),(6, false)
insert into root.t1.wf01.wt01(timestamp, temperature, status) values (7, 15.3, true)
insert into root.t1.wf01.wt01(timestamp, temperature, status) values (8, 18.3, false),(9, 23.1, false)
insert into root.t1.wf01.wt01(timestamp, temperature, status) values (10, 22.3, true),(11, 18.8, false),(12, 24.4, true)
select count(status) from root.t1.wf01.wt01
select count(temperature) from root.t1.wf01.wt01
insert into root.t1.wf01.wt01(timestamp) values(1)
insert into root.t1.wf01.wt01(timestamp, s1) values(1, 1.0), (2, 'hello')
insert into root.t1.d99.wt01(timestamp, s1, s2) values(100, null, 1), (101, null, 2)
CREATE TIMESERIES root.t1.d1.s1 WITH DATATYPE=double, ENCODING=PLAIN
INSERT INTO root.t1.d1(timestamp, s1) VALUES (6, 10),(7,12),(8,14),(9,160),(10,null),(11,58)
insert into root.t1.d99.wt01(timestamp, s1, s2) values(1618283005586000, 1, 1), (1618283005586001, 1, 2)
insert into root.sg1.d1(time,s1) values(604800010,1)
flush
insert into root.sg1.d1(time,s1) values(604799990,1), (604800001,1)
flush
select s1 from root.sg1.d1
