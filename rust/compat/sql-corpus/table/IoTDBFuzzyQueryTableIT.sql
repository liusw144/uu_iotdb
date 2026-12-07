CREATE DATABASE TestFuzzyQuery
USE TestFuzzyQuery
CREATE TABLE likeTest(device_id STRING TAG, s1 TEXT FIELD, s2 STRING FIELD, s3 STRING FIELD)
INSERT INTO likeTest(time, device_id, s1, s2, s3) VALUES(1,'d1', 'abcdef', 'a%', '\')
INSERT INTO likeTest(time, device_id, s1, s2, s3) VALUES(2,'d1', '_abcdef', '\_a%','\')
INSERT INTO likeTest(time, device_id, s1, s2, s3) VALUES(3,'d1', 'abcdef%', '%_\%','\')
USE TestFuzzyQuery
SELECT s1 FROM likeTest where s1 LIKE s2
SELECT s1 FROM likeTest where s1 LIKE s2 ESCAPE s3
