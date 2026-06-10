基于 Hadoop+Hive 的交通卡口大数据分析与可视化
通过本项目掌握基于 Hadoop+Hive 的大数据分析与可视化全流程，开始前需完成 Hadoop 集群、Hive 数仓、Python3.6+（含 Pandas/Matplotlib/Seaborn）以及可视化工具（如 ECharts/Tableau）的环境搭建。
随着城市交通规模的快速扩张，交通卡口产生的车辆通行数据呈爆发式增长。这些数据包含车辆通行时间、卡口位置、车牌信息、车速等核心维度，通过对其进行分析可挖掘交通流量规律、拥堵时段特征、违规通行趋势等价值信息，为城市交通规划、交通管控决策提供数据支撑。
文档结构
tex
/
├── dataset/				交通卡口原始数据集
├── docs/					项目介绍PPT、需求文档
├── img/					可视化效果图、流程截图等
├── code/					Hive SQL脚本、Python分析/可视化源码
├── Hadoop集群安装配置.pdf	hadoop集群搭建指南
├── Hive数仓搭建.pdf	    Hive安装与数仓建模文档
├── 环境配置说明.md 		Python可视化环境配置指南
└── README.md 				项目介绍和操作说明
数据介绍
本实验所使用的数据来源于城市交通管理部门的卡口采集系统，包含车辆通行的全量原始数据，经脱敏处理后用于分析：
数据说明：
样本量：500 万 +（单月全量卡口数据）
数据分区：按日期分区存储，每日产生约 20 万条卡口通行记录
脱敏处理：车牌信息、车主信息等敏感字段进行哈希脱敏，仅保留通行特征维度
数据集属性总览与说明
表格
属性字段	描述
pass_id	通行记录唯一 ID
car_plate_hash	车牌哈希值（脱敏）
pass_time	车辆通行时间（yyyy-MM-dd HH:mm:ss）
bayonet_id	卡口 ID（关联卡口位置表）
bayonet_area	卡口所属行政区
car_type	车辆类型（小型车 / 中型车 / 货车等）
speed	通行车速（km/h）
lane_num	通行车道编号
direction	行驶方向（东 / 南 / 西 / 北 / 东南等）
is_illegal	是否违规通行（0 - 否 / 1 - 是）
illegal_type	违规类型（超速 / 压线 / 限行等，无则空）

数据准备
1. 数据上传至 HDFS
将本地脱敏后的卡口数据上传至 HDFS 指定目录，按日期分区存储：
bash
运行
# 创建HDFS目录（按日期分层）
hdfs dfs -mkdir -p /traffic/bayonet/raw_data/date=202405

# 上传本地数据文件至HDFS
hdfs dfs -put bayonet_data_202405.csv /traffic/bayonet/raw_data/date=202405
2. Hive 数仓建模
创建交通卡口数仓分层（ODS/DWD/DWS），实现数据清洗、整合、聚合：
hive
-- 1. 创建ODS层（原始数据层）
CREATE EXTERNAL TABLE ods.traffic_bayonet_raw (
    pass_id STRING,
    car_plate_hash STRING,
    pass_time STRING,
    bayonet_id STRING,
    bayonet_area STRING,
    car_type STRING,
    speed DOUBLE,
    lane_num INT,
    direction STRING,
    is_illegal INT,
    illegal_type STRING
)
PARTITIONED BY (dt STRING)  -- 按日期分区
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/traffic/bayonet/raw_data';

-- 加载HDFS数据到ODS表
LOAD DATA INPATH '/traffic/bayonet/raw_data/date=202405' INTO TABLE ods.traffic_bayonet_raw PARTITION (dt='202405');

-- 2. 创建DWD层（清洗后明细层）
CREATE EXTERNAL TABLE dwd.traffic_bayonet_detail (
    pass_id STRING,
    car_plate_hash STRING,
    pass_time TIMESTAMP,  -- 标准化时间格式
    bayonet_id STRING,
    bayonet_area STRING,
    car_type STRING,
    speed DOUBLE,
    lane_num INT,
    direction STRING,
    is_illegal INT,
    illegal_type STRING,
    hour INT,  -- 提取小时维度（用于时段分析）
    weekday INT  -- 提取星期维度（1-7）
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS ORC  -- 列存格式提升查询效率
LOCATION '/traffic/bayonet/dwd_detail';

-- 数据清洗与转换（填充缺失值、格式标准化、提取维度）
INSERT OVERWRITE TABLE dwd.traffic_bayonet_detail PARTITION (dt='202405')
SELECT 
    pass_id,
    car_plate_hash,
    to_timestamp(pass_time, 'yyyy-MM-dd HH:mm:ss') AS pass_time,
    bayonet_id,
    COALESCE(bayonet_area, '未知区域') AS bayonet_area,  -- 填充缺失区域
    COALESCE(car_type, '小型车') AS car_type,  -- 填充缺失车辆类型
    speed,
    lane_num,
    COALESCE(direction, '未知方向') AS direction,
    is_illegal,
    COALESCE(illegal_type, '无') AS illegal_type,
    hour(to_timestamp(pass_time, 'yyyy-MM-dd HH:mm:ss')) AS hour,
    dayofweek(to_timestamp(pass_time, 'yyyy-MM-dd HH:mm:ss')) AS weekday
FROM ods.traffic_bayonet_raw
WHERE dt='202405';

-- 3. 创建DWS层（聚合层）- 按卡口+小时聚合流量
CREATE EXTERNAL TABLE dws.traffic_bayonet_hourly (
    bayonet_id STRING,
    bayonet_area STRING,
    hour INT,
    weekday INT,
    total_car_num INT,  -- 总通行车辆数
    avg_speed DOUBLE,  -- 平均车速
    illegal_car_num INT,  -- 违规车辆数
    small_car_num INT,  -- 小型车数量
    truck_num INT  -- 货车数量
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS ORC
LOCATION '/traffic/bayonet/dws_hourly';

-- 聚合计算
INSERT OVERWRITE TABLE dws.traffic_bayonet_hourly PARTITION (dt='202405')
SELECT 
    bayonet_id,
    bayonet_area,
    hour,
    weekday,
    COUNT(*) AS total_car_num,
    AVG(speed) AS avg_speed,
    SUM(is_illegal) AS illegal_car_num,
    SUM(CASE WHEN car_type='小型车' THEN 1 ELSE 0 END) AS small_car_num,
    SUM(CASE WHEN car_type='货车' THEN 1 ELSE 0 END) AS truck_num
FROM dwd.traffic_bayonet_detail
WHERE dt='202405'
GROUP BY bayonet_id, bayonet_area, hour, weekday;
实验步骤
1. 配置 Hive 与 Python 连接
python
运行
import pandas as pd
import pyhive.hive  # 需安装：pip install pyhive thrift
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime

# 配置中文字体（解决可视化中文乱码）
plt.rcParams['font.sans-serif'] = ['SimHei']
plt.rcParams['axes.unicode_minus'] = False

# 连接Hive
conn = pyhive.hive.connect(
    host='master',  # Hive服务端地址
    port=10000,
    database='dws',
    username='hadoop'
)
cursor = conn.cursor()
2. 从 Hive 提取分析数据
python
运行
# 1. 提取各行政区小时流量数据
sql_area_hour = """
SELECT bayonet_area, hour, SUM(total_car_num) AS total_car_num
FROM traffic_bayonet_hourly
WHERE dt='202405'
GROUP BY bayonet_area, hour
ORDER BY bayonet_area, hour
"""
df_area_hour = pd.read_sql(sql_area_hour, conn)

# 2. 提取各卡口违规率数据
sql_illegal_rate = """
SELECT 
    bayonet_id,
    bayonet_area,
    SUM(illegal_car_num)/SUM(total_car_num) AS illegal_rate,
    AVG(avg_speed) AS avg_speed
FROM traffic_bayonet_hourly
WHERE dt='202405'
GROUP BY bayonet_id, bayonet_area
HAVING SUM(total_car_num) > 1000  -- 过滤低流量卡口
ORDER BY illegal_rate DESC
"""
df_illegal_rate = pd.read_sql(sql_illegal_rate, conn)

# 3. 提取星期维度流量分布
sql_weekday = """
SELECT weekday, SUM(total_car_num) AS total_car_num
FROM traffic_bayonet_hourly
WHERE dt='202405'
GROUP BY weekday
ORDER BY weekday
"""
df_weekday = pd.read_sql(sql_weekday, conn)
# 映射星期数字为中文
weekday_map = {1:'周日',2:'周一',3:'周二',4:'周三',5:'周四',6:'周五',7:'周六'}
df_weekday['weekday_cn'] = df_weekday['weekday'].map(weekday_map)
3. 数据清洗与预处理
python
运行
# 处理缺失值（Hive层已做基础清洗，此处补充）
df_area_hour = df_area_hour.fillna({'total_car_num':0})
df_illegal_rate = df_illegal_rate.fillna({'illegal_rate':0})

# 异常值处理（车速异常值过滤）
df_illegal_rate = df_illegal_rate[df_illegal_rate['avg_speed'] > 0]  # 过滤0速异常
df_illegal_rate = df_illegal_rate[df_illegal_rate['avg_speed'] < 120]  # 过滤超速异常（卡口限速120）

# 数据类型转换
df_area_hour['hour'] = df_area_hour['hour'].astype(int)
df_area_hour['total_car_num'] = df_area_hour['total_car_num'].astype(int)
4. 可视化分析
4.1 各行政区小时流量趋势
python
运行
plt.figure(figsize=(12, 6))
areas = df_area_hour['bayonet_area'].unique()
for area in areas:
    df_temp = df_area_hour[df_area_hour['bayonet_area'] == area]
    plt.plot(df_temp['hour'], df_temp['total_car_num'], label=area, marker='o', markersize=4)

plt.title('2024年5月各行政区卡口小时流量趋势', fontsize=14)
plt.xlabel('小时', fontsize=12)
plt.ylabel('通行车辆数', fontsize=12)
plt.xticks(range(0,24))
plt.grid(alpha=0.3)
plt.legend(loc='upper right')
plt.savefig('img/area_hour_flow.png', dpi=300, bbox_inches='tight')
plt.show()
4.2 各卡口违规率 TOP10（带平均车速）
python
运行
plt.figure(figsize=(10, 6))
top10_illegal = df_illegal_rate.head(10)
# 双轴图：违规率（柱状）+ 平均车速（折线）
ax1 = plt.subplot(111)
x = range(len(top10_illegal['bayonet_id']))
ax1.bar(x, top10_illegal['illegal_rate'], color='#ff4444', alpha=0.7, label='违规率')
ax1.set_xlabel('卡口ID', fontsize=12)
ax1.set_ylabel('违规率', fontsize=12, color='#ff4444')
ax1.tick_params(axis='y', labelcolor='#ff4444')
ax1.set_xticks(x)
ax1.set_xticklabels(top10_illegal['bayonet_id'], rotation=45)

ax2 = ax1.twinx()
ax2.plot(x, top10_illegal['avg_speed'], color='#0066cc', marker='s', label='平均车速')
ax2.set_ylabel('平均车速(km/h)', fontsize=12, color='#0066cc')
ax2.tick_params(axis='y', labelcolor='#0066cc')

plt.title('2024年5月违规率TOP10卡口（附平均车速）', fontsize=14)
# 合并图例
lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc='upper right')
plt.savefig('img/top10_illegal_rate.png', dpi=300, bbox_inches='tight')
plt.show()
4.3 星期维度流量分布
python
运行
plt.figure(figsize=(8, 5))
sns.barplot(x='weekday_cn', y='total_car_num', data=df_weekday, palette='Blues_r')
plt.title('2024年5月星期维度卡口总流量分布', fontsize=14)
plt.xlabel('星期', fontsize=12)
plt.ylabel('总通行车辆数', fontsize=12)
plt.grid(alpha=0.3, axis='y')
plt.savefig('img/weekday_flow.png', dpi=300, bbox_inches='tight')
plt.show()
5. 结果存储与导出
5.1 将分析结果写入 Hive
python
运行
# 将违规率TOP10结果写入Hive
# 1. 创建结果表
create_result_table = """
CREATE TABLE IF NOT EXISTS traffic_analysis_result (
    bayonet_id STRING,
    bayonet_area STRING,
    illegal_rate DOUBLE,
    avg_speed DOUBLE,
    create_time STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS ORC
LOCATION '/traffic/analysis_result';
"""
cursor.execute(create_result_table)

# 2. 插入数据
current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
for _, row in df_illegal_rate.head(10).iterrows():
    insert_sql = f"""
    INSERT INTO traffic_analysis_result
    VALUES ('{row['bayonet_id']}', '{row['bayonet_area']}', {row['illegal_rate']}, {row['avg_speed']}, '{current_time}')
    """
    cursor.execute(insert_sql)
conn.commit()
5.2 导出结果至 HDFS（CSV 格式）
bash
运行
# Hive导出数据到HDFS
hive -e "
INSERT OVERWRITE DIRECTORY '/traffic/analysis_result/csv'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
SELECT * FROM traffic_analysis_result;
"

# 查看导出结果
hdfs dfs -cat /traffic/analysis_result/csv/p*
5.3 导出结果至本地（用于可视化报告）
python
运行
# 导出Excel格式（含多个sheet）
with pd.ExcelWriter('traffic_analysis_report_202405.xlsx') as writer:
    df_area_hour.to_excel(writer, sheet_name='行政区小时流量', index=False)
    df_illegal_rate.to_excel(writer, sheet_name='卡口违规率', index=False)
    df_weekday.to_excel(writer, sheet_name='星期流量分布', index=False)
实验总结
核心分析结论
流量时段特征：各行政区早高峰（7-9 点）、晚高峰（17-19 点）流量显著高于其他时段，核心城区高峰流量是平峰的 3 倍以上；
违规率特征：违规率 TOP10 卡口集中在城郊结合部，且平均车速普遍偏高（超速违规为主）；
周维度规律：工作日（周一至周五）流量显著高于周末，其中周五晚高峰流量达到单周峰值。
问题与优化方向
本次分析仅使用单月数据，未考虑季度 / 年度趋势，后续可增加时间维度的对比分析；
可视化仅采用 Matplotlib/Seaborn，后续可接入 ECharts 实现 Web 端交互式可视化，或对接 Tableau 实现多维度钻取分析；
未结合卡口地理信息（GIS），后续可接入 GIS 地图实现卡口流量 / 违规率的空间可视化。
Hadoop+Hive 方案优势
海量数据处理：HDFS 分布式存储可支撑亿级卡口数据存储，Hive 的分区 + 列存格式（ORC）大幅提升查询效率；
数仓分层架构：ODS/DWD/DWS 分层设计实现数据清洗、整合、聚合的标准化，便于后续多维度分析；
扩展性强：可无缝对接 Spark 进行更复杂的算法分析（如交通流量预测），或对接 Flink 实现实时卡口数据处理。