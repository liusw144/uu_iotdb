create aligned timeseries root.sg.d1(s1(alias1) int32 tags('tag1'='v1', 'tag2'='v2'), s2 double attributes('attr3'='v3'))
CREATE TIMESERIES root.sg.d0.s0 WITH DATATYPE=INT32
CREATE TIMESERIES root.sg.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT,COMPDEV=2
CREATE TIMESERIES root.sg.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT, COMPDEV=0.01, COMPMINTIME=2, COMPMAXTIME=15
CREATE DEVICE TEMPLATE t1 (s1 INT64 encoding=RLE compressor=SNAPPY, s2 INT32)
CREATE DEVICE TEMPLATE t2 aligned(s1 INT64 encoding=RLE compressor=SNAPPY, s2 INT32)
SET DEVICE TEMPLATE t1 to root.sg.d2
SET DEVICE TEMPLATE t2 to root.sg.d3
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg.d2
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg.d3
set ttl to root.sg.d3 60000
show timeseries root.sg.**
show timeseries root.sg.** where time>0
insert into root.sg.d0(timestamp,s0, s1, s2) values(1,1,1,1)
insert into root.sg.d1(timestamp,s1,s2) values(2,2,2)
insert into root.sg.d2(timestamp,s1,s2) values(3,3,3)
insert into root.sg.d3(timestamp,s1,s2) values(now(),4,4)
show timeseries root.sg.** where time>0
count timeseries root.sg.** where time>0
show timeseries root.sg.** where time>1
count timeseries root.sg.** where time>1
show timeseries root.sg.** where time!=1
count timeseries root.sg.** where time!=1
show timeseries root.sg.** where time<2
count timeseries root.sg.** where time<2
show timeseries root.sg.** where time=1
count timeseries root.sg.** where time=1
CREATE USER user1 'password123456'
GRANT READ_SCHEMA ON root.sg.d0.s1 TO USER user1
GRANT READ_SCHEMA ON root.sg.d3.s1 TO USER user1
show timeseries root.sg.** where time>0
count timeseries root.sg.** where time>0
GRANT READ_DATA ON root.sg.d0.s1 TO USER user1
GRANT READ_DATA ON root.sg.d3.s1 TO USER user1
show timeseries root.sg.** where time>0
count timeseries root.sg.** where time>0
CREATE DATABASE root.view_count
CREATE TIMESERIES root.view_count.src.s1 WITH DATATYPE = INT32, ENCODING = PLAIN
CREATE TIMESERIES root.view_count.src.s2 WITH DATATYPE = INT32, ENCODING = PLAIN
CREATE VIEW root.view_count.dst.v1 AS SELECT s1 FROM root.view_count.src
count timeseries root.view_count.**
insert into root.view_count.src(timestamp,s1) values(1,1)
count timeseries root.view_count.** where time>0
show timeseries root.view_count.** where time>0
count timeseries root.view_count.dst.** where time>0
show timeseries root.view_count.dst.** where time>0
show devices root.sg.*
show devices root.sg.* where time>0
insert into root.sg.d0(timestamp,s0, s1, s2) values(1,1,1,1)
insert into root.sg.d1(timestamp,s1,s2) values(2,2,2)
insert into root.sg.d2(timestamp,s1,s2) values(3,3,3)
insert into root.sg.d3(timestamp,s1,s2) values(now(),4,4)
show devices root.sg.* where time>0
count devices root.sg.* where time>0
show devices root.sg.* where time>1
count devices root.sg.* where time>1
show devices root.sg.* where time!=1
count devices root.sg.* where time!=1
show devices root.sg.* where time<2
count devices root.sg.* where time<2
show devices root.sg.* where time=1
count devices root.sg.* where time=1
CREATE USER user1 'password123456'
GRANT READ_SCHEMA ON root.sg.d0.s1 TO USER user1
GRANT READ_SCHEMA ON root.sg.d3.s1 TO USER user1
show devices root.sg.* where time>0
count devices root.sg.* where time>0
GRANT READ_DATA ON root.sg.d0.s1 TO USER user1
GRANT READ_DATA ON root.sg.d3.s1 TO USER user1
show devices root.sg.* where time>0
count devices root.sg.* where time>0
