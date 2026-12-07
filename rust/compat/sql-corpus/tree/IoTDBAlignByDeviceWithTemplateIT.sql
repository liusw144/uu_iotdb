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
SELECT * FROM root.sg1.d1 order by time desc offset 1 limit 1 ALIGN BY DEVICE
SELECT * FROM root.sg2.d1 order by time desc offset 1 limit 1 ALIGN BY DEVICE
SELECT * FROM root.sg1.** ALIGN BY DEVICE
SELECT * FROM root.sg2.** ALIGN BY DEVICE
SELECT *, s1 FROM root.sg1.** ALIGN BY DEVICE
SELECT *, s1 FROM root.sg2.** ALIGN BY DEVICE
SELECT * FROM root.sg1.d1,root.sg1.d2,root.sg1.d6 ALIGN BY DEVICE
SELECT * FROM root.sg2.d1,root.sg2.d2,root.sg2.d6 ALIGN BY DEVICE
SELECT * FROM root.sg1.** OFFSET 1 LIMIT 2 ALIGN BY DEVICE
SELECT * FROM root.sg2.** OFFSET 1 LIMIT 2 ALIGN BY DEVICE
SELECT * FROM root.sg1.** ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg1.** ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg2.** ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg1.** ALIGN BY DEVICE
SELECT s3,s1,s_null FROM root.sg1.** ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg2.** ALIGN BY DEVICE
SELECT s3,s1,s_null FROM root.sg2.** ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg1.** OFFSET 1 LIMIT 2 ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg2.** OFFSET 1 LIMIT 2 ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg1.** ORDER BY TIME DESC ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg2.** ORDER BY TIME DESC ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg1.** ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s1 FROM root.sg2.** ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE time < 5 ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE time < 5 ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg1.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE s_null > 1 ORDER BY TIME ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE s_null > 1 ORDER BY TIME ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE time < 5 ORDER BY DEVICE DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE time < 5 ORDER BY DEVICE DESC LIMIT 4 ALIGN BY DEVICE
SELECT * FROM root.sg1.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY DEVICE DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY DEVICE ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE s_null > 1 ORDER BY DEVICE ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE s_null > 1 ORDER BY DEVICE ALIGN BY DEVICE
SELECT * FROM root.sg1.** WHERE s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY DEVICE DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** WHERE s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY DEVICE DESC ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** WHERE time < 5 ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** WHERE time < 5 ORDER BY TIME DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY TIME DESC ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY TIME DESC ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** WHERE s_null > 1 ORDER BY TIME ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** WHERE s_null > 1 ORDER BY TIME ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** where s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY TIME DESC OFFSET 1 LIMIT 1 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** where s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY TIME DESC OFFSET 1 LIMIT 1 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** WHERE time < 5 ORDER BY DEVICE DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** WHERE time < 5 ORDER BY DEVICE DESC LIMIT 4 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY DEVICE DESC ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** where time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1 ORDER BY DEVICE DESC ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** WHERE s_null > 1 ORDER BY DEVICE ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** WHERE s_null > 1 ORDER BY DEVICE ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg1.** where s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY DEVICE DESC OFFSET 1 LIMIT 1 ALIGN BY DEVICE
SELECT s3,s2 FROM root.sg2.** where s_null > 1 or (time > 1 and time < 5 and s3>=11 and s3<=1111 and s1 != 11.1) ORDER BY DEVICE DESC OFFSET 1 LIMIT 1 ALIGN BY DEVICE
SELECT s1 as aa, s2 as bb, s3, s2 FROM root.sg1.** ALIGN BY DEVICE
SELECT s1 as aa, s2 as bb, s3, s2 FROM root.sg2.** ALIGN BY DEVICE
SELECT s1 as a, s1 as b FROM root.sg1.** ALIGN BY DEVICE
SELECT s1 as a, s1 as b FROM root.sg2.** ALIGN BY DEVICE
SELECT * FROM root.sg1.** order by s2 asc, s1 desc ALIGN BY DEVICE
SELECT * FROM root.sg2.** order by s2 asc, s1 desc ALIGN BY DEVICE
SELECT s3 FROM root.sg1.** order by s2 asc, s1 desc ALIGN BY DEVICE
SELECT s3 FROM root.sg2.** order by s2 asc, s1 desc ALIGN BY DEVICE
SELECT s3 FROM root.sg1.** order by s1+s3 desc ALIGN BY DEVICE
SELECT s3 FROM root.sg2.** order by s1+s3 desc ALIGN BY DEVICE
SELECT * FROM root.sg1.** slimit 3
SELECT * FROM root.sg2.** slimit 3
select count(s1+1) from root.sg1.** align by device
select count(s1+1) from root.sg2.** align by device
select s1 from root.sg1.** where s1 align by device
select s1 from root.sg2.** where s1 align by device
SELECT * FROM root.sg1.** slimit 1 soffset 1 ALIGN BY DEVICE
SELECT * FROM root.sg2.** slimit 1 soffset 1 ALIGN BY DEVICE
SELECT *, s1 FROM root.sg1.** slimit 2 soffset 1 ALIGN BY DEVICE
SELECT *, s1 FROM root.sg2.** slimit 2 soffset 1 ALIGN BY DEVICE
SELECT * FROM root.sg1.d1,root.sg1.d2,root.sg1.d6 soffset 1 slimit 1 ALIGN BY DEVICE
SELECT * FROM root.sg2.d1,root.sg2.d2,root.sg2.d6 soffset 1 slimit 1 ALIGN BY DEVICE
SELECT * FROM root.sg1.** where time>=now()-1ms and time<=now() ORDER BY TIME DESC ALIGN BY DEVICE
SELECT * FROM root.sg2.** where time>=now()-1ms and time<=now() ORDER BY TIME DESC ALIGN BY DEVICE
