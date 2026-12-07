CREATE DATABASE test
USE test
CREATE TABLE table1(device_id STRING TAG, ts TIMESTAMP FIELD, s1 INT32 FIELD)
INSERT INTO table1(time,device_id,ts,s1) values(2025/07/08 01:18:51.123456789,'d1',2025/07/08 01:18:51.123456789,1)
INSERT INTO table1(time,device_id,ts,s1) values(2025/07/08 02:18:51.123456789,'d1',2025/07/08 02:18:51.123456789,2)
INSERT INTO table1(time,device_id,ts,s1) values(2025/07/09 00:17:50.123456789,'d1',2025/07/09 00:17:50.123456789,3)
FLUSH
SELECT time, extract(year from time),extract(quarter from time),extract(month from time),extract(week from time),extract(day from time),extract(dow from time),extract(doy from time),extract(hour from time),extract(minute from time),extract(second from time),extract(ms from time) FROM table1 order by time limit 1
SELECT time,extract(year from time),extract(quarter from time),extract(month from time),extract(week from time),extract(day from time),extract(dow from time),extract(doy from time),extract(hour from time),extract(minute from time),extract(second from time),extract(ms from time) FROM table1 order by time limit 1
SELECT time, extract(us from time),extract(ns from time) FROM table1 order by time limit 1
SELECT time, extract(us from time),extract(ns from time) FROM table1 order by time limit 1
SELECT time, s1 FROM table1 where extract(hour from time) > 1
SELECT time, s1 FROM table1 where extract(hour from ts) > 1
SELECT time, s1 FROM table1 where extract(hour from ts) + 1 > 2
SELECT time, s1 FROM table1 where extract(hour from time) >= 2
SELECT time, s1 FROM table1 where extract(hour from ts) >= 2
SELECT time, s1 FROM table1 where extract(hour from ts) + 1>= 3
SELECT time, s1 FROM table1 where extract(hour from time) > 9
SELECT time, s1 FROM table1 where extract(hour from ts) > 9
SELECT time, s1 FROM table1 where extract(hour from ts) + 1 > 10
SELECT time, s1 FROM table1 where extract(hour from time) >= 10
SELECT time, s1 FROM table1 where extract(hour from ts) >= 10
SELECT time, s1 FROM table1 where extract(hour from ts)+1>= 11
SELECT time, s1 FROM table1 where extract(hour from time) < 1
SELECT time, s1 FROM table1 where extract(hour from ts) < 1
SELECT time, s1 FROM table1 where extract(hour from ts) + 1< 2
SELECT time, s1 FROM table1 where extract(hour from time) <= 0
SELECT time, s1 FROM table1 where extract(hour from ts) <= 0
SELECT time, s1 FROM table1 where extract(hour from ts) +1<= 1
SELECT time, s1 FROM table1 where extract(hour from time) = 0
SELECT time, s1 FROM table1 where extract(hour from ts) = 0
SELECT time, s1 FROM table1 where extract(hour from ts) +1= 1
SELECT time, s1 FROM table1 where extract(hour from time) < 9
SELECT time, s1 FROM table1 where extract(hour from ts) < 9
SELECT time, s1 FROM table1 where extract(hour from ts) + 1 < 10
SELECT time, s1 FROM table1 where extract(hour from time) <= 8
SELECT time, s1 FROM table1 where extract(hour from ts) <= 8
SELECT time, s1 FROM table1 where extract(hour from ts) +1<= 9
SELECT time, s1 FROM table1 where extract(hour from time) = 8
SELECT time, s1 FROM table1 where extract(hour from ts) = 8
SELECT time, s1 FROM table1 where extract(hour from ts) +1= 9
SELECT time, s1 FROM table1 where extract(hour from time) != 0
SELECT time, s1 FROM table1 where extract(hour from ts) != 0
SELECT time, s1 FROM table1 where extract(hour from ts) +1!= 1
SELECT time, s1 FROM table1 where extract(hour from time) between 1 and 2
SELECT time, s1 FROM table1 where extract(hour from ts) between 1 and 2
SELECT time, s1 FROM table1 where extract(hour from ts) +1 between 2 and 3
SELECT time, s1 FROM table1 where extract(hour from time) != 8
SELECT time, s1 FROM table1 where extract(hour from ts) != 8
SELECT time, s1 FROM table1 where extract(hour from ts) +1 != 9
SELECT time, s1 FROM table1 where extract(hour from time) between 9 and 10
SELECT time, s1 FROM table1 where extract(hour from ts) between 9 and 10
SELECT time, s1 FROM table1 where extract(hour from ts) +1 between 10 and 11
SELECT extract(hour from cast(s1 AS TIMESTAMP)) FROM table1 order by time limit 1
SELECT extract(hour from 2025/07/08 01:18:51) FROM table1 order by time limit 1
