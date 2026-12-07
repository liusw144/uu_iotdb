CREATE DATABASE root.st1
CREATE TIMESERIES root.st1.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
flush
delete from root.st1.wf01.wt01.* where time<500
