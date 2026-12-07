create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=double, encoding=plain, compression=uncompressed
create function ConsecutiveSequences as 'org.apache.iotdb.library.series.UDTFConsecutiveSequences'
create function ConsecutiveWindows as 'org.apache.iotdb.library.series.UDTFConsecutiveWindows'
select ConsecutiveSequences(d1.s1,d1.s2) from root.vehicle
select ConsecutiveSequences(d2.s1,d2.s2) from root.vehicle
select ConsecutiveSequences(d1.s1,d1.s2,'gap'='5m') from root.vehicle
select ConsecutiveSequences(d2.s1,d2.s2,'gap'='5m') from root.vehicle
select ConsecutiveWindows(d1.s1,d1.s2,'length'='10m') from root.vehicle
select ConsecutiveWindows(d2.s1,d2.s2,'length'='10m') from root.vehicle
select ConsecutiveWindows(d1.s1,d1.s2,'length'='10m','gap'='5m') from root.vehicle
select ConsecutiveWindows(d2.s1,d2.s2,'length'='10m','gap'='5m') from root.vehicle
