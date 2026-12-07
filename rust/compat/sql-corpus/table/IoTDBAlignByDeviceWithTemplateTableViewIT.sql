CREATE database root.sg1
CREATE schema template t1 (s1 FLOAT encoding=RLE, s2 BOOLEAN encoding=PLAIN compression=SNAPPY, s3 INT32)
SET SCHEMA TEMPLATE t1 to root.sg1
INSERT INTO root.sg1.d1(timestamp,s1,s2,s3) values(1,1.1,false,1), (2,2.2,false,2)
INSERT INTO root.sg1.d2(timestamp,s1,s2,s3) values(1,11.1,false,11), (2,22.2,false,22)
INSERT INTO root.sg1.d3(timestamp,s1,s2,s3) values(1,111.1,true,null), (4,444.4,true,44)
INSERT INTO root.sg1.d4(timestamp,s1,s2,s3) values(1,1111.1,true,1111), (5,5555.5,false,5555)
CREATE database root.sg2
CREATE schema template t2 aligned (s1 FLOAT encoding=RLE, s2 BOOLEAN encoding=PLAIN compression=SNAPPY, s3 INT32)
SET SCHEMA TEMPLATE t2 to root.sg2
INSERT INTO root.sg2.d1(timestamp,s1,s2,s3) values(1,1.1,false,1), (2,2.2,false,2)
INSERT INTO root.sg2.d2(timestamp,s1,s2,s3) values(1,11.1,false,11), (2,22.2,false,22)
INSERT INTO root.sg2.d3(timestamp,s1,s2,s3) values(1,111.1,true,null), (4,444.4,true,44)
INSERT INTO root.sg2.d4(timestamp,s1,s2,s3) values(1,1111.1,true,1111), (5,5555.5,false,5555)
CREATE database db
use db
create view table1(device_id STRING TAG, s1 FLOAT FIELD, s2 BOOLEAN FIELD, s3 INT32 FIELD) as root.sg2.**
SELECT time, device_id, s3, s1, s2 FROM table1 order by device_id
SELECT *, s1 FROM table1 order by device_id
SELECT * FROM table1 where device_id = 'd1' or device_id = 'd2' or device_id = 'd6' order by device_id
SELECT * FROM table1 order by device_id, time OFFSET 1 LIMIT 2
SELECT * FROM table1 ORDER BY time DESC, device_id ASC
SELECT * FROM table1 ORDER BY time DESC, device_id LIMIT 4
SELECT time, device_id, s3, s1 FROM table1 order by device_id
use db
SELECT s3,s1,s_null FROM table1 order by device_id
SELECT time, device_id, s3,s1 FROM table1 order by device_id,time OFFSET 1 LIMIT 2
SELECT time, device_id, s3,s1 FROM table1 ORDER BY TIME DESC, device_id
SELECT time, device_id, s3,s1 FROM table1 ORDER BY time DESC, device_id LIMIT 4
SELECT * FROM table1 WHERE time < 5 ORDER BY TIME desc, device_id LIMIT 4
SELECT * FROM table1 where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY time DESC, device_id
use db
SELECT * FROM table1 WHERE s_null > 1 order by device_id
SELECT * FROM table1 WHERE time < 5 ORDER BY device_id DESC, time LIMIT 4
SELECT * FROM table1 where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY device_id DESC
SELECT time, device_id, s3, s2 FROM table1 WHERE time < 5 ORDER BY time DESC, device_id LIMIT 4
SELECT time, device_id, s3,s2 FROM table1 where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY time DESC, device_id
SELECT time, device_id, s3,s2 FROM table1 WHERE time < 5 ORDER BY device_id DESC, time LIMIT 4
SELECT time, device_id, s3,s2 FROM table1 where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY device_id DESC, time asc
SELECT s1 as aa, s2 as bb, s3, s2, time, device_id FROM table1 order by device_id
SELECT time, device_id, s1 as a, s1 as b FROM table1 order by device_id
SELECT time, device_id, s3, s1, s2 FROM table1 order by s2 asc, s1 desc, device_id
SELECT time, device_id, s3 FROM table1 order by s2 asc, s1 desc
SELECT time, device_id, s3 FROM table1 order by s1+s3 desc
select s1 from table1 where s1
SELECT * FROM table1 where time>=now()-1d and time<=now() ORDER BY time DESC
