create timeseries root.ln.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, status0) values(now(), false)
flush
create timeseries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, status1) values(now(), true)
flush
show timeseries root.ln.**
select count(*) from root.ln.** group by level=1
show timeseries root.ln.**
select count(*) from root.ln.** group by level=1
create device template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
set device template t1 to root.sg1
create timeseries using device template on root.sg1.d1
insert into root.sg1.d1(time, s1, s2, s3) values(0, 1, 2, 3)
flush
create timeseries using device template on root.sg1.d2
insert into root.sg1.d2(time, s1, s2, s3) values(0, 1, 2, 3)
flush
count timeseries root.sg1.**
select count(*) from root.sg1.** group by level=1
count timeseries root.sg1.**
select count(*) from root.sg1.** group by level=1
