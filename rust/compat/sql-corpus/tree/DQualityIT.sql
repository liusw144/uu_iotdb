create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=double, encoding=plain, compression=uncompressed
create function completeness as 'org.apache.iotdb.library.dquality.UDTFCompleteness'
create function timeliness as 'org.apache.iotdb.library.dquality.UDTFTimeliness'
create function consistency as 'org.apache.iotdb.library.dquality.UDTFConsistency'
create function validity as 'org.apache.iotdb.library.dquality.UDTFValidity'
select completeness(d1.s1) from root.vehicle
select completeness(d1.s2) from root.vehicle
select completeness(d2.s1) from root.vehicle
select completeness(d2.s2) from root.vehicle
select timeliness(d1.s1) from root.vehicle
select timeliness(d1.s2) from root.vehicle
select timeliness(d2.s1) from root.vehicle
select timeliness(d2.s2) from root.vehicle
select consistency(d1.s1) from root.vehicle
select consistency(d1.s2) from root.vehicle
select consistency(d2.s1) from root.vehicle
select consistency(d2.s2) from root.vehicle
select validity(d1.s1) from root.vehicle
select validity(d1.s2) from root.vehicle
select validity(d2.s1) from root.vehicle
select validity(d2.s2) from root.vehicle
