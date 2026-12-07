CREATE TIMESERIES root.ipv6_rest.d1.s1 WITH DATATYPE=INT64
INSERT INTO root.ipv6_rest.d1(time, s1) VALUES (1, 100)
SELECT s1 FROM root.ipv6_rest.d1
SELECT s1 FROM root.ipv6_mqtt.d1 WHERE time = 1
