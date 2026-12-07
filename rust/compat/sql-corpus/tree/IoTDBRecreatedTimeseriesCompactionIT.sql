CREATE DATABASE root.repro
CREATE TIMESERIES root.repro.s1 WITH DATATYPE=INT64
INSERT INTO root.repro(time, s1) VALUES (1, 1)
FLUSH
DELETE TIMESERIES root.repro.s1
CREATE TIMESERIES root.repro.s1 WITH DATATYPE=INT64
INSERT INTO root.repro(time, s1) VALUES (2, 2)
FLUSH
SET CONFIGURATION 'enable_seq_space_compaction'='true'
SELECT s1 FROM root.repro
