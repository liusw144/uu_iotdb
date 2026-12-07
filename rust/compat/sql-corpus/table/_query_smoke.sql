CREATE DATABASE qdb
USE qdb
CREATE TABLE sensors (region TAG, device TAG, model ATTRIBUTE, temp DOUBLE FIELD, hum INT32 FIELD)
INSERT INTO sensors(time, region, device, model, temp, hum) VALUES (1000, 'us', 'd1', 'M1', 20.5, 50), (2000, 'us', 'd1', 'M1', 25.0, 55), (3000, 'us', 'd2', 'M2', 30.0, 60), (1500, 'eu', 'd3', 'M1', 18.0, 45)
SELECT * FROM sensors ORDER BY time ASC
SELECT time, device, temp FROM sensors WHERE region = 'us' AND time >= 1500 ORDER BY time DESC LIMIT 1 OFFSET 1
SELECT device, hum FROM sensors WHERE model = 'M1' AND hum > 45 ORDER BY time ASC
SELECT device, temp FROM sensors WHERE device IN ('d1', 'd3') AND time <= 1500 ORDER BY time ASC
FLUSH
SELECT * FROM sensors ORDER BY time ASC
SELECT time, device, temp FROM sensors WHERE region = 'us' AND time >= 1500 ORDER BY time DESC LIMIT 1 OFFSET 1
