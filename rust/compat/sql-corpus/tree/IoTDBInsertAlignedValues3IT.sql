CREATE ALIGNED TIMESERIES root.lz.dev.GPS(S1 INT32 encoding=PLAIN compressor=SNAPPY, S2 INT32 encoding=PLAIN compressor=SNAPPY, S3 INT32 encoding=PLAIN compressor=SNAPPY)
flush
select S3 from root.lz.dev.GPS
select S2 from root.lz.dev.GPS
select S1 from root.lz.dev.GPS
