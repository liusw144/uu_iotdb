SHOW AI_DEVICES
drop model sundial
drop model sundial
SHOW MODELS
CREATE DATABASE concurrent_db
CREATE TABLE concurrent_db.AI (s DOUBLE FIELD)
SHOW AI_DEVICES
LOAD MODEL unknown TO DEVICES 'cpu,0,1'
LOAD MODEL sundial TO DEVICES '999'
LOAD MODEL sundial TO DEVICES '0,0'
SHOW AINODES
set configuration "trusted_uri_pattern"='.*'
