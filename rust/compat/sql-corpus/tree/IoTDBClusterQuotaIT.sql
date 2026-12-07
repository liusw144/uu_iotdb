CREATE DATABASE root.sg1
CREATE DATABASE root.sg2
CREATE DEVICE TEMPLATE t1 (s1 INT64, s2 DOUBLE)
SET DEVICE TEMPLATE t1 TO root.sg2
create timeseries root.sg1.d0.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d0.s1 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d1.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d1.s1 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries of device template on root.sg2.d1
create timeseries root.sg1.d3.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries of device template on root.sg2.d2
delete database root.sg2
delete timeseries root.sg1.d0.s0
SET DEVICE TEMPLATE t1 TO root.sg1.d4
create timeseries of device template on root.sg1.d4
create timeseries root.sg1.d1.s3 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d3.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
