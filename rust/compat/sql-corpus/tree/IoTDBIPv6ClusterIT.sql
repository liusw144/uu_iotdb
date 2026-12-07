CREATE DATABASE root.ipv6_cluster
CREATE TIMESERIES root.ipv6_cluster.d1.s1 INT64
INSERT INTO root.ipv6_cluster.d1(time, s1) VALUES (1, 300)
SELECT s1 FROM root.ipv6_cluster.d1
