create timeseries root.sg1.d3.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries of device template on root.sg2.d2
delete database root.sg2
delete timeseries root.sg1.d0.s0
SET DEVICE TEMPLATE t1 TO root.sg1.d4
create timeseries of device template on root.sg1.d4
create timeseries root.sg1.d1.s3 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d3.s0 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.sg1.d1.s4 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
insert into root.sg1.d1(timestamp,s4) values(1,1.0)
insert into root.sg1.d4(timestamp,s4) values(1,1.0)
