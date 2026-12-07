insert into root.vehicle.d0(time, s1) values (0, 1)
flush
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (4, 1)
insert into root.vehicle.d0(time, s1) values (3, 1), (0, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (0, 1)
flush
select * from root.vehicle.**
flush
flush
create timeSeries root.ln.wf01.wt01.boolean boolean
create timeSeries root.ln.wf01.wt01.int32 int32
create timeSeries root.ln.wf01.wt01.int64 int64
create timeSeries root.ln.wf01.wt01.float float
create timeSeries root.ln.wf01.wt01.double double
create timeSeries root.ln.wf01.wt01.time_stamp timestamp
create timeSeries root.ln.wf01.wt01.date date
create timeSeries root.ln.wf01.wt01.text text
create timeSeries root.ln.wf01.wt01.string string
create timeSeries root.ln.wf01.wt01.blob blob
create aligned timeSeries root.ln.wf01.wt02(int32 int32, boolean boolean)
insert into root.ln.wf01.wt01(time, boolean, int32, int64, float, double, time_stamp, date, text, string, blob) values (20000, false, 123, 321, 13.3, 14.4, now(), '2000-12-13', 'abc', 'def', X'f103')
insert into root.ln.wf01.wt02(time, int32, boolean) values (20000, 123, false)
insert into root.ln.wf01.wt11(time, redundant_data) values (20000, -1)
flush
show timeSeries root.ln.wf01.wt01.*
show devices root.ln.wf01.wt02
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (4, 1)
insert into root.vehicle.d0(time, s1) values (3, 1), (0, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
select s88, s77, s66, s55, s44, s33 from root.s1
create database root.sg_nonAligned
create TIMESERIES root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s0 with datatype=boolean, encoding=RLE,compressor=snappy
create timeseries root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s1 with datatype=int32, encoding=PLAIN,compressor=LZ4
create timeseries root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s2 with datatype=int64,encoding=gorilla,compressor=uncompressed
create timeseries root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s3 with datatype=float,encoding=chimp,compressor=gzip
create timeseries root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s4 with datatype=double,encoding=ts_2diff,compressor=zstd
create timeseries root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`.s5 with datatype=text,encoding=dictionary,compressor=lzma2
insert into root.sg_nonAligned.`非对齐序列带有encoding和压缩方式`(time,s1, s2,s3,s4,s0,s5) values(1,1,10,5.39,5.51234,true,''),(11,null,20,5.39,15.51234,false,'第2条 device_nonAligned'),(21,3,null,5.39,25.51234,true,'第3条device_nonAligned'),(31,4,40,null,35.51234,true,'第4条device_nonAligned'),(41,5,50,5.39,null,false,'第5条device_nonAligned'),(51,6,60,5.39,55.51234,null,'第6条device_nonAligned'),(61,7,70,5.39,65.51234,false,null),(71,8,80,5.39,75.51234,false,'第8条device_nonAligned'),(81,9,90,5.39,85.51234,false,'第9条device_nonAligned'),(91,10,100,5.39,95.51234,false,'第10条device_nonAligned'),(101,11,110,5.39,105.51234,false,'第11条device_nonAligned'),(111,12,120,5.39,115.51234,false,'第12条device_nonAligned'),(121,13,130,5.39,125.51234,false,'第13条device_nonAligned'),(131,14,140,5.39,135.51234,false,'第14条device_nonAligned'),(141,15,150,5.39,145.51234,false,'第15条'),(151,16,160,5.39,155.51234,false,'第16条'),(161,17,170,5.39,165.51234,false,'第17条'),(171,18,180,5.39,175.51234,false,'第18条'),(181,19,190,5.39,185.51234,false,'第19条'),(191,20,200,5.39,195.51234,false,'第20条'),(201,21,210,5.39,null,false,'第21条')
flush
delete timeseries root.sg_nonAligned.非对齐序列带有encoding和压缩方式.s0
count timeseries root.sg_nonAligned.非对齐序列带有encoding和压缩方式.*
drop pipe if exists test_history
drop pipe if exists test_realtime
drop database root.**
delete timeseries root.sg_nonAligned.非对齐序列带有encoding和压缩方式.s1
count timeseries root.sg_nonAligned.非对齐序列带有encoding和压缩方式.*
count timeseries root.sg_nonAligned.非对齐序列带有encoding和压缩方式.*
