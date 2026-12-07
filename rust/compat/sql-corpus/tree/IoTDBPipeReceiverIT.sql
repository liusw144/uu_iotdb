CREATE DATABASE root.pipe_receiver_session
CREATE TIMESERIES root.pipe_receiver_session.d1.s1 WITH DATATYPE=INT32,ENCODING=RLE
CREATE USER legacyNoUsePipe 'StrngPsWd@623452'
CREATE DATABASE root.legacy_tsfile_auth
CREATE USER legacyTsFileUser 'StrngPsWd@623453'
GRANT SYSTEM ON root.** TO USER legacyTsFileUser
CREATE DATABASE root.legacy_poc
INSERT INTO root.legacy_poc.d1(time,s1) VALUES (1,1),(2,2)
CREATE USER pipeHack 'StrngPsWd@623451'
GRANT SYSTEM ON root.** TO USER pipeHack
SELECT s1 FROM root.legacy_poc.d1
SHOW DATABASES
