stop pipe a2b
alter pipe a2b modify source ('source.pattern'='root.test2')
alter pipe a2b replace source ('source'='iotdb-source', 'source.path'='root.test1.**')
alter pipe a2b modify sink ('sink.batch.enable'='false')
start pipe a2b
alter pipe a2b replace processor ('processor'='tumbling-time-sampling-processor')
alter pipe a2b modify sink ('connector.batch.enable'='true')
alter pipe a2b modify source ()
alter pipe a2b replace source ()
alter pipe a2b replace processor ()
alter pipe a2b modify sink ()
insert into root.db.d1 (time, at1) values (1000, 1), (1500, 2), (2000, 3), (2500, 4), (3000, 5)
flush
select * from root.db.**
alter pipe a2b modify source('source' = 'iotdb-source','source.path'='root.db.d2.**', 'source.inclusion'='all') modify processor ('processor.tumbling-time.interval-seconds'='2')
insert into root.db.d2 (time, at1) values (11000, 1), (11500, 2), (12000, 3), (12500, 4), (13000, 5)
flush
insert into root.db.d1 (time, at1) values (11000, 1), (11500, 2), (12000, 3), (12500, 4), (13000, 5)
flush
select * from root.db.** where time > 10000
create timeSeries root.db.d2.at2 int32
count timeSeries root.db.**
insert into root.db.d1 (time, at1) values (1000, 1), (1500, 2), (2000, 3), (2500, 4), (3000, 5)
flush
count timeSeries root.db.**
alter pipe a2b modify source ('history.enable'='true')
count timeSeries root.db.**
insert into root.db.d1(time, s1) values (1, 1), (2, 2)
flush
select * from root.db.d1
delete from root.db.d1.s1 where time >= 1 and time <= 2
select * from root.db.d1
alter pipe a2b modify sink ('sink.batch.enable'='true')
select * from root.db.d1
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.d1
select * from root.db.d1
