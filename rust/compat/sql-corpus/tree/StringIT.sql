create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=text, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=text, encoding=plain, compression=uncompressed
create function regexmatch as 'org.apache.iotdb.library.string.UDTFRegexMatch'
create function regexreplace as 'org.apache.iotdb.library.string.UDTFRegexReplace'
create function regexsplit as 'org.apache.iotdb.library.string.UDTFRegexSplit'
create function strreplace as 'org.apache.iotdb.library.string.UDTFStrReplace'
select regexmatch(d1.s1,"regex"="\d+\.\d+\.\d+\.\d+", "group"="0") from root.vehicle
select regexreplace(d1.s1,"regex"="192\.168\.0\.(\d+)", "replace"="cluster-$1") from root.vehicle
select regexsplit(d2.s1, "regex"=",", "index"="-1") from root.vehicle
select strreplace(d2.s1,"target"=",", "replace"="/", "limit"="2") from root.vehicle
