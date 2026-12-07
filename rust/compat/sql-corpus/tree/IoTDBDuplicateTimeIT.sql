create timeseries root.db.d1.s1 with datatype=INT32,encoding=PLAIN
insert into root.db.d1(time,s1) values (2,2)
insert into root.db.d1(time,s1) values (3,3)
flush
insert into root.db.d1(time,s1) values (2,20)
insert into root.db.d1(time,s1) values (5,5)
insert into root.db.d1(time,s1) values (6,6)
flush root.db true
insert into root.db.d1(time,s1) values (5,50)
flush
SELECT s1 FROM root.db.d1 where time = 5
