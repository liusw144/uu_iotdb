CREATE DATABASE cn_removal
USE cn_removal
CREATE TABLE devices (device STRING TAG, value INT64 FIELD)
SELECT count(value) FROM devices
