create database traffic;
use traffic;

create external table traffic(
    car string,
    sensor string,
    road string,
    speed int,
    time string,
    is_jam int
)
row format delimited fields terminated by ','
location '/traffic/data';

select * from traffic limit 10;

select sensor, count(*) as cnt from traffic group by sensor order by cnt desc;

select sensor, sum(is_jam) as jam from traffic group by sensor order by jam desc;
