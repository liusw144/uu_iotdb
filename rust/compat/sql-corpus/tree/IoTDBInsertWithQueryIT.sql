create timeseries root.fans.d0.s2 with datatype = timestamp
insert into root.fans.d0(time,s2) values(-999999,-9999999)
insert into root.fans.d0(time,s2) values(1900-01-01 10:00:00,1900-01-01 10:00:00)
SELECT s2 FROM root.fans.d0
flush
select * from root.fans.**
select * from root.fans.**
SELECT count(s0) FROM root.fans.d0
SELECT count(s0) FROM root.fans.d0 WHERE time<-1
SELECT min_time(s0) FROM root.fans.d0
SELECT max_time(s0) FROM root.fans.d0 WHERE time<-1
