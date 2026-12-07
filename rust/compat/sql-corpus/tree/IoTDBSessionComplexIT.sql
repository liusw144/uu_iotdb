insert into root.sg1.d1(timestamp,s1, s2, s3) values(100, 1,2,3)
select * from root.sg1.d1
select s1 from root.sg1.d1 align by device
FLUSH
FLUSH root.sg1
SET CONFIGURATION 'enable_auto_create_schema'='false'
drop timeseries root.sg1.d1.**, root.sg1.d2.**
