CREATE DATABASE root.sg1
CREATE ALIGNED TIMESERIES root.sg1.d1.vector1(s1 FLOAT encoding=PLAIN compressor=UNCOMPRESSED,s2 INT64 encoding=RLE)
CREATE DATABASE root.sg1
CREATE ALIGNED TIMESERIES root.sg1.d1.vector1(s1 FLOAT encoding=PLAIN compressor=UNCOMPRESSED,s2 INT64 encoding=RLE)
DELETE TIMESERIES root.sg1.d1.vector1.s1
CREATE ALIGNED TIMESERIES root.sg1.d1.vector1(s1 DOUBLE encoding=PLAIN compressor=SNAPPY)
SHOW TIMESERIES root.sg1.**
create aligned timeseries root.sg2.d (s2 int64, s3 int64)
create timeseries root.sg2.d.s1 with datatype=INT64
insert into root.sg2.d (time, s4) values (-1, 1)
select * from root.sg2.d
