CREATE DATABASE root.ln.wf01.wt01
CREATE DATABASE root.ln.wf01.wt02
CREATE DATABASE root.ln1.wf01.wt01
CREATE DATABASE root.ln2.wf01.wt01
CREATE TIMESERIES root.ln.wf01.wt01.status WITH DATATYPE = BOOLEAN, ENCODING = PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.temperature WITH DATATYPE = FLOAT, ENCODING = RLE, compressor = SNAPPY, 'MAX_POINT_NUMBER' = '3'
CREATE ALIGNED TIMESERIES root.ln.wf01.wt02(s1 INT32, s2 DOUBLE)
CREATE TIMESERIES root.ln1.wf01.wt01.status WITH DATATYPE = BOOLEAN, ENCODING = PLAIN
CREATE TIMESERIES root.ln1.wf01.wt01.temperature WITH DATATYPE = FLOAT, ENCODING = RLE, compressor = SNAPPY, 'MAX_POINT_NUMBER' = '3'
CREATE TIMESERIES root.ln2.wf01.wt01.status WITH DATATYPE = BOOLEAN, ENCODING = PLAIN
CREATE TIMESERIES root.ln2.wf01.wt01.temperature WITH DATATYPE = FLOAT, ENCODING = RLE, compressor = SNAPPY, 'MAX_POINT_NUMBER' = '3'
show timeseries root.ln.wf01.wt01.status
show timeseries root.ln.**
show timeseries root.ln.*.wt01.*
show timeseries root.ln*.**
show timeseries root.a.b
show timeseries root.ln*.** where timeseries contains 'tat'
show timeseries root.ln.** where timeseries contains 'wf01.wt01'
show timeseries root.ln.** where dataType=BOOLEAN
show databases root.ln*.**
show databases root.ln.wf01.**
show databases root.ln.wf01.wt01.status
set ttl to root.ln.wf01.wt02 8888
show devices root.ln.** with database
show devices root.ln.wf01.wt01.temperature
CREATE DATABASE root.sg1
CREATE DATABASE root.sg2
CREATE DEVICE TEMPLATE t1 (s1 INT64, s2 DOUBLE)
CREATE DEVICE TEMPLATE t2 aligned (s1 INT64, s2 DOUBLE)
SET DEVICE TEMPLATE t1 TO root.sg1.d1
SET DEVICE TEMPLATE t2 TO root.sg1.d2
SET DEVICE TEMPLATE t1 TO root.sg2.d1
SET DEVICE TEMPLATE t2 TO root.sg2.d2
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg1.d2
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg2.d1
CREATE TIMESERIES OF DEVICE TEMPLATE ON root.sg2.d2
show devices root.** where template is not null
show devices root.sg2.** with database where template = 't2'
set ttl to root.ln.wf01.wt02 8888
show devices root.ln.**
show devices root.ln.wf01.wt01.temperature
show devices root.** where device contains 'wt02'
set ttl to root.ln.wf01.wt02 8888
show devices root.l*.wf01.w*
show devices root.ln.*f01.*
show devices root.l*.*f*.*1
show child paths root.ln
show child nodes root.ln
COUNT TIMESERIES root.ln.**
COUNT TIMESERIES root.ln*.**
COUNT TIMESERIES root.ln*.**
CREATE DATABASE root.count_it
CREATE TIMESERIES root.count_it.src.s1 WITH DATATYPE = INT32, ENCODING = PLAIN
CREATE TIMESERIES root.count_it.src.s2 WITH DATATYPE = INT32, ENCODING = PLAIN
CREATE VIEW root.count_it.dst.v1 AS SELECT s1 FROM root.count_it.src
COUNT TIMESERIES root.count_it.**
COUNT TIMESERIES root.**
ALTER timeseries root.ln1.wf01.wt01.status ADD TAGS tag1=v1, tag2=v2
ALTER timeseries root.ln2.wf01.wt01.status ADD TAGS tag1=v1
COUNT TIMESERIES root.ln1.** where TAGS(tag1) = v1
COUNT TIMESERIES where TAGS(tag1) = v1
COUNT TIMESERIES where TAGS(tag3) = v3
COUNT TIMESERIES root.** where TIMESERIES contains 'wf01.wt01'
COUNT TIMESERIES root.ln.** where TIMESERIES contains 's'
COUNT DEVICES root.ln.**
COUNT DEVICES root.ln*.**
COUNT DEVICES root.ln.wf01.wt01.temperature
count databases root.ln.**
count databases root.ln*.**
count databases root.ln.wf01.wt01.status
COUNT TIMESERIES root.ln*.** group by level=1
COUNT TIMESERIES root.ln*.** group by level=3
COUNT TIMESERIES root.ln*.**.status group by level=2
COUNT TIMESERIES root.ln*.** group by level=5
ALTER timeseries root.ln1.wf01.wt01.status ADD TAGS tag1=v1, tag2=v2
ALTER timeseries root.ln2.wf01.wt01.status ADD TAGS tag1=v1
COUNT TIMESERIES root.** where TAGS(tag1) = v1 group by level=1
COUNT TIMESERIES root.** where TAGS(tag2) = v2 group by level=3
COUNT TIMESERIES root.**.status where TAGS(tag1) = v1 group by level=2
COUNT TIMESERIES root.** where TAGS(tag3) = v3 group by level=2
COUNT TIMESERIES root.** where TIMESERIES contains 'wf01.wt01' group by level=1
COUNT TIMESERIES root.ln.** where TIMESERIES contains 's' group by level=3
COUNT NODES root.ln*.** level=1
COUNT NODES root.ln level=1
COUNT NODES root.ln.wf01.** level=1
COUNT NODES root.ln.wf01.* level=2
COUNT NODES root.ln.wf01.* level=3
COUNT NODES root.ln.wf01.* level=4
create aligned timeseries root.sg.d(s1(alias1) int32 tags('tag1'='v1', 'tag2'='v2'), s2 double attributes('attr3'='v3'))
show timeseries root.sg.d.*
insert into root.ln.wf01.wt01(time, status) values(1, 1)
insert into root.ln.wf01.wt01(time, temperature) values(2, 1)
show latest timeseries root.ln.wf01.wt01.*
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT,COMPDEV=2
CREATE TIMESERIES root.sg1.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT, COMPDEV=0.01, COMPMINTIME=2, COMPMAXTIME=15
SHOW TIMESERIES root.sg1.d0.*
delete timeseries root.sg1.d0.*
