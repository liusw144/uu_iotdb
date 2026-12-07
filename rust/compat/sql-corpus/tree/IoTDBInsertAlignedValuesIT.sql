insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)
insert into root.t1.wf01.wt01(time, status, temperature) aligned values (5000, true, 20.1)
insert into root.t1.wf01.wt01(time, status, temperature) aligned values (6000, true, 22)
select status from root.t1.wf01.wt01
select status, temperature from root.t1.wf01.wt01
DELETE DATABASE root.t1
insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)
insert into root.t1.wf01.wt01(time, status) aligned values (5000, true)
insert into root.t1.wf01.wt01(time, temperature) aligned values (6000, 22)
select status from root.t1.wf01.wt01
select status, temperature from root.t1.wf01.wt01
DELETE DATABASE root.t1
insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)
insert into root.t1.wf01.wt01(time, status) aligned values (5000, true)
insert into root.t1.wf01.wt01(time, temperature) aligned values (5000, 20.1)
insert into root.t1.wf01.wt01(time, temperature) aligned values (6000, 22)
select status from root.t1.wf01.wt01
select status, temperature from root.t1.wf01.wt01
flush
select status from root.t1.wf01.wt01
select status, temperature from root.t1.wf01.wt01
DELETE DATABASE root.t1
insert into root.sg.d1(time,s2) aligned values(1,2)
insert into root.sg.d1(time,s1) aligned values(1,2)
select s1, s2 from root.sg.d1
flush
select s1, s2 from root.sg.d1
DELETE DATABASE root.sg
insert into root.t1.wf01.wt01(time, status, temperature) aligned values(11000, 100)
DELETE DATABASE root.t1
insert into root.t1.wf01.wt01(time, status, temperature) aligned values(11000, 100, 300, 400)
DELETE DATABASE root.t1
CREATE ALIGNED TIMESERIES root.lz.dev.GPS(latitude INT32 encoding=PLAIN compressor=SNAPPY, longitude INT32 encoding=PLAIN compressor=SNAPPY)
insert into root.lz.dev.GPS(time,latitude,longitude) aligned values(1,1.3,6.7)
DELETE DATABASE root.lz
CREATE ALIGNED TIMESERIES root.lz.dev.GPS2(latitude INT32 encoding=PLAIN compressor=SNAPPY, longitude INT32 encoding=PLAIN compressor=SNAPPY)
insert into root.lz.dev.GPS2(time,latitude,longitude) values(1,123,456)
DELETE DATABASE root.lz
create ALIGNED timeseries root.db.d_aligned(s01 INT64 encoding=RLE)
insert into root.db.d_aligned(time, s01) aligned values (4000, 123)
insert into root.db.d_aligned(time, s01) values (5000, 456)
create timeseries root.db.d_not_aligned.s01 INT64 encoding=RLE
insert into root.db.d_not_aligned(time, s01) values (4000, 987)
insert into root.db.d_not_aligned(time, s01) aligned values (5000, 654)
select s01 from root.db.d_aligned
select s01 from root.db.d_not_aligned
DELETE DATABASE root.db
CREATE TIMESERIES root.lz.dev.GPS3.latitude with datatype=INT32
CREATE TIMESERIES root.lz.dev.GPS3.longitude with datatype=INT32
insert into root.lz.dev.GPS3(time,latitude,longitude) aligned values(1,123,456)
DELETE DATABASE root.lz
insert into root.sg_device(time, status) aligned values (4000, true)
select ** from root.sg_device
DELETE DATABASE root.sg_device
insert into root.t1.wf01.wt01(time, s3, status, status) aligned values(100, true, 20.1, 20.2)
DELETE DATABASE root.t1
insert into root.sg1.d1(time, s1, s2) aligned values(10, 2, 2), (11, 3, '3'), (12,12.11,false)
DELETE DATABASE root.sg1
insert into root.sg1.d1(time, s98, s99) aligned values(10, 2, 271840880000000000000000)
DELETE DATABASE root.sg1
