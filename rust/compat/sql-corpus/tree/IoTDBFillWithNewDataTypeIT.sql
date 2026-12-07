create timeseries root.db.d1.s1 BOOLEAN encoding=PLAIN
create timeseries root.db.d1.s2 FLOAT encoding=RLE
create timeseries root.db.d1.s3 TEXT encoding=PLAIN
create timeseries root.db.d1.s4 INT32 encoding=PLAIN
create timeseries root.db.d1.s5 INT64 encoding=PLAIN
create timeseries root.db.d1.s6 DOUBLE encoding=PLAIN
create timeseries root.db.d1.s7 timestamp encoding=PLAIN
create timeseries root.db.d1.s8 string encoding=PLAIN
create timeseries root.db.d1.s9 blob encoding=PLAIN
create timeseries root.db.d1.s10 date encoding=PLAIN
insert into root.db.d1(time,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1,true,1.1,'hello1',1,1,1.9,1997-01-01T08:00:00.001+08:00,'Hong Kong',X'486f6e67204b6f6e6720426c6f6221','1997-07-01')
insert into root.db.d1(time,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(3,false,1.3,'hello3',3,3,2.1,1997-01-03T08:00:00.001+08:00,'Hong Kong-3',X'486f6e67204b6f6e6720426c6f6224','1997-07-03')
insert into root.db.d1(time,s2) values(2,1.2)
select s2,s7,s8,s9,s10 from root.db.d1 fill(2)
select s2,s7,s8,s9,s10 from root.db.d1 fill('1997-07-02')
select s2,s7,s8,s9,s10 from root.db.d1 fill('Hong Kong-2')
select s2,s7,s8,s9,s10 from root.db.d1 fill(previous)
select s2,s7,s8,s9,s10 from root.db.d1 fill(linear)
