show timeseries
SHOW DATABASES
count timeseries root.sg.**
create timeseries root.sg2.d.s1 with datatype=INT64
select s1 from root.sg2.d
create timeseries root.sg2.d.s1 with datatype=INT64
create timeseries root.sg2.d.s1 with datatype=UNKNOWN
create timeseries root.sg2.d.s1 with datatype=VECTOR
create timeseries root.sg2.d.s1 with datatype=YES
create device template t1 (s1 UNKNOWN, s2 boolean)
create device template t1 (s1 VECTOR, s2 boolean)
create timeseries root.sg2.d.s1 with datatype=INT64
create aligned timeseries root.sg2.d (s2 int64, s3 int64)
insert into root.sg2.d (time, s4) aligned values (-1, 1)
select * from root.sg2.d
