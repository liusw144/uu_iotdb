CREATE ALIGNED TIMESERIES root.lz.dev.GPS(S1 INT32 encoding=PLAIN compressor=SNAPPY, S2 INT32 encoding=PLAIN compressor=SNAPPY, S3 INT32 encoding=PLAIN compressor=SNAPPY)
flush
select S3 from root.lz.dev.GPS
select S2 from root.lz.dev.GPS
select S1 from root.lz.dev.GPS
DELETE DATABASE root.lz
DELETE DATABASE root.sg
insert into root.sg.d1(time, s1,s2) aligned values(1,'aa','bb')
insert into root.sg.d1(time, s1,s2) aligned values(1,'aa','bb')
insert into root.sg.d1(time, s1,s2) aligned values(1,'aa','bb')
flush
insert into root.sg.d1(time, s1,s2) aligned values(1,'aa','bb')
DELETE DATABASE root.lz
DELETE DATABASE root.sg
create aligned timeseries root.sg.d1(s1 int32, s2 int32, s3 int32)
insert into root.sg.d1(time,s1) values(3,1)
insert into root.sg.d1(time,s1) values(1,1)
insert into root.sg.d1(time,s1) values(2,1)
insert into root.sg.d1(time,s2) values(2,2)
insert into root.sg.d1(time,s2) values(1,2)
insert into root.sg.d1(time,s2) values(3,2)
insert into root.sg.d1(time,s3) values(1,3)
insert into root.sg.d1(time,s3) values(3,3)
select count(s1), count(s2), count(s3) from root.sg.d1
flush
select count(s1), count(s2), count(s3) from root.sg.d1
DELETE DATABASE root.lz
DELETE DATABASE root.sg
