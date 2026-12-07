CREATE DATABASE root.db
INSERT INTO root.db.d1(timestamp, s1) VALUES (100, 100), (200, 200), (300, 300)
FLUSH
DELETE FROM root.db.d1.s1 WHERE time <= 200
FLUSH
SELECT COUNT(s1) FROM root.db.d1
SELECT s1 FROM root.db.d1 WHERE time <= 200
