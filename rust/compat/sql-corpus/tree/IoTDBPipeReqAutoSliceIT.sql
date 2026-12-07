flush
flush
select * from root.test.** ORDER BY time ASC
create timeseries root.test.db.status with datatype=INT32,encoding=PLAIN
create timeseries root.test.db.temperature with datatype=INT32,encoding=PLAIN
