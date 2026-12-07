create timeseries root.test.d1.s1(alias3) with dataType= int32
create timeseries root.test.d1.s2(alias2) with dataType= int32
create timeseries root.test.d1.s3(alias1) with dataType= int32
insert into root.test.d1(timestamp,s1,s2,s3) values(1,1,2,3)
create aligned timeseries root.test.d2 (s1 (alias3) int32,s2 (alias2) int32,s3 (alias1) int32)
insert into root.test.d2(timestamp,s1,s2,s3) values(2,2,3,4)
select last alias3 from root.test.d1
select last alias3,alias2,alias1 from root.test.d1 order by timeseries desc
select last alias3,alias2,alias1 from root.test.d1 order by timeseries desc
select last alias3,alias2,alias1 from root.test.d1 order by timeseries
select last alias3,alias2,alias1 from root.test.d1 order by timeseries
select last alias3,alias2,alias1 from root.test.d2 order by timeseries desc
select last alias3,alias2,alias1 from root.test.d2 order by timeseries desc
select last alias3,alias2,alias1 from root.test.d2 order by timeseries
select last alias3,alias2,alias1 from root.test.d2 order by timeseries
select last alias3,alias2,alias1 from root.test.* order by timeseries
