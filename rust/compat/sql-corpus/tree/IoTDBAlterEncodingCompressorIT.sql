create timeSeries root.vehicle.wind.a int32
alter timeSeries root set STORAGE_PROPERTIES encoding=PLAIN
alter timeSeries root.nonExist.** set STORAGE_PROPERTIES encoding=PLAIN
alter timeSeries if exists root.nonExist.** set STORAGE_PROPERTIES encoding=PLAIN
Alter encoding & compressor shall not fail when timeSeries not exists if set if exists
alter timeSeries if exists root.vehicle.** set STORAGE_PROPERTIES encoding=aaa
alter timeSeries if exists root.vehicle.** set STORAGE_PROPERTIES compressor=aaa
alter timeSeries if exists root.vehicle.** set STORAGE_PROPERTIES falseKey=aaa
alter timeSeries if exists root.vehicle.** set STORAGE_PROPERTIES encoding=DICTIONARY
alter timeSeries root.** set STORAGE_PROPERTIES encoding=Plain, compressor=LZMA2
SHOW TIMESERIES
create user IoTDBUser '!@#$!dfdfzvd343'
grant write on root.vehicle.wind.a to user IoTDBUser
create timeSeries root.vehicle.wind.b int32
alter timeSeries root.vehicle.** set STORAGE_PROPERTIES encoding=PLAIN, compressor=LZMA2
alter timeSeries root.vehicle.wind.a, root.__audit.** set STORAGE_PROPERTIES encoding=PLAIN, compressor=LZMA2
alter timeSeries if permitted root.vehicle.**, root.__audit.** set STORAGE_PROPERTIES encoding=GORILLA, compressor=GZIP
Alter encoding & compressor shall not fail when no privileges if set if permitted
alter timeSeries if permitted root.nonExist.** set STORAGE_PROPERTIES encoding=GORILLA, compressor=GZIP
Alter encoding & compressor shall not fail if the intersected paths are empty
SHOW TIMESERIES root.__audit.**._0.password
SHOW TIMESERIES root.vehicle.wind.b
SHOW TIMESERIES root.vehicle.wind.a
