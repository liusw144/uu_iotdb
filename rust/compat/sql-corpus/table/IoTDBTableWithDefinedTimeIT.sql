CREATE DATABASE user_defined_time
CREATE DATABASE user_defined_time_for_view
use user_defined_time
create table default_not_assign_time(device string tag, s1 int32 field)
describe default_not_assign_time
create table time_in_first(date_time timestamp time, device string tag, s1 int32 field)
describe time_in_first
create table time_not_in_first(device string tag, date_time timestamp time, s1 int32 field)
describe time_not_in_first
create table with_multi_time(time_type timestamp time, device string tag, date_time timestamp time, s1 int32 field)
create table time_other_type(device string tag, date_time int64 time, s1 int32 field)
create table shared_time_name(device string tag, time int64 field, s1 int32 field)
create timeseries root.tt.device.s1 with datatype=int32
use user_defined_time_for_view
create view default_not_assign_time(device string tag, s1 int32 field) as root.tt.**
describe default_not_assign_time
create view time_in_first(date_time timestamp time, device string tag, s1 int32 field) as root.tt.**
describe time_in_first
create view time_not_in_first(device string tag, date_time timestamp time, s1 int32 field) as root.tt.**
describe time_not_in_first
create view with_multi_time(time_type timestamp time, device string tag, date_time timestamp time, s1 int32 field) as root.tt.**
create view time_other_type(device string tag, date_time int64 time, s1 int32 field) as root.tt.**
create view shared_time_time(device string tag, time int64 field, s1 int32 field) as root.tt.**
use user_defined_time
create table table_time(device string tag, s1 int32 field, record_time timestamp time)
alter table table_time add column d_datetime timestamp time
