insert into root.db.d1(time, s1) values (1, 1)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.**
select * from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
flush
create database root.ln
create timeseries root.db.d1.s2 with datatype=BOOLEAN,encoding=PLAIN
insert into root.db.d1(time, s1) values (2, 2)
flush
select s1 from root.db.d1
count timeseries root.db.**
count timeseries root.ln.**
count databases root.db
count databases root.ln
create database root.ln0
create timeseries root.db.d1.s3 with datatype=BOOLEAN,encoding=PLAIN
insert into root.db.d1(time, s1) values (3, 3)
flush
select s1 from root.db.d1
count timeseries root.ln0.**
count timeseries root.db.**
count databases root.ln0
count databases root.db
select s1 from root.db.d1
count timeseries root.db.**
count timeseries root.ln0.**
count databases
insert into root.db.d1(time, s1) values (1, 1)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select * from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select * from root.db.**
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
insert into root.db.d1(time, s1) values (2, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select count(*) from root.db.**
flush
flush
flush
flush
select * from root.db.**
select * from root.db.**
flush
flush
select * from root.db.**
select * from root.db.**
create pipe testPipe with sink ( 'sink'='iotdb-thrift-sink', 'sink.ip'='127.0.0.1', 'sink.port'='6668' )
drop pipe testPipe
show pipes
start pipe testPipe
stop pipe testPipe
create pipePlugin TestProcessor as 'org.apache.iotdb.db.pipe.example.TestProcessor' USING URI 'xxx'
drop pipePlugin TestProcessor
show pipePlugins
create pipe testPipe with sink ( 'sink'='write-back-sink' )
show pipes
start pipe testPipe
stop pipe testPipe
drop pipe testPipe
create pipePlugin TestProcessor as 'org.apache.iotdb.db.pipe.example.TestProcessor' USING URI 'xxx'
show pipe plugins
