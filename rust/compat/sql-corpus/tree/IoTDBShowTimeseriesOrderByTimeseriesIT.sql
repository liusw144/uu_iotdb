CREATE DATABASE root.db1
CREATE DATABASE root.db2
show timeseries root.db*.** order by timeseries
show timeseries root.db1.** order by timeseries desc offset 1 limit 2
create timeseries root.db1.devX.a with datatype=INT32, encoding=RLE, compression=SNAPPY
show timeseries root.db1.** order by timeseries
delete timeseries root.db2.devC.**
show timeseries root.db2.** order by timeseries
delete timeseries root.db1.devB.x
create timeseries root.db1.devC.m0 with datatype=INT32, encoding=RLE, compression=SNAPPY
create timeseries root.db1.devZ.z with datatype=INT32, encoding=RLE, compression=SNAPPY
show timeseries root.db1.** order by timeseries offset 2 limit 2
show latest timeseries order by timeseries
CREATE DATABASE root.db1
create timeseries root.db1.devA.s1 with datatype=INT32, encoding=RLE, compression=SNAPPY
create timeseries root.db1.devA.s2 with datatype=INT32, encoding=RLE, compression=SNAPPY
create timeseries root.db1.devB.s1 with datatype=INT32, encoding=RLE, compression=SNAPPY
show timeseries root.db1.** where time > 3 order by timeseries desc
CREATE DATABASE root.ln
create timeseries root.ln.wf01.wt01.status with datatype=INT32, encoding=RLE, compression=SNAPPY
create timeseries root.ln.wf02.wt01.status with datatype=INT32, encoding=RLE, compression=SNAPPY
create timeseries root.ln.wf02.wt02.status with datatype=INT32, encoding=RLE, compression=SNAPPY
show timeseries root.ln.** where timeseries contains 'wf02.wt' order by timeseries offset 1 limit 1
CREATE DATABASE root.sg1
create device template t1 (s1 INT32, s0 INT32)
set device template t1 to root.sg1.d1
create timeseries using device template on root.sg1.d1
set device template t1 to root.sg1.d2
create timeseries using device template on root.sg1.d2
show timeseries root.sg1.** order by timeseries desc offset 2 limit 2
alter device template t1 add (s00 INT32)
show timeseries root.sg1.** order by timeseries offset 3 limit 3
