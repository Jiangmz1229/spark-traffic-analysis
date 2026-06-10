# 大数据分析：统计10万条交通卡口流量
from collections import Counter

# 读取 HDFS 下载的 10 万条全量数据
with open("full_100000_data.csv", "r", encoding="utf-8") as f:
    lines = f.readlines()

# 统计每个卡口的车流量
sensor_list = []
for line in lines[1:]:  # 跳过表头
    parts = line.strip().split(",")
    if len(parts) >= 2:
        sensor = parts[1]
        sensor_list.append(sensor)

result = Counter(sensor_list)

# 写入结果文件（给可视化使用）
with open("result.csv", "w", encoding="utf-8") as f:
    for sensor, cnt in sorted(result.items()):
        f.write(f"{sensor},{cnt}\n")

print("✅ 10 万条数据统计完成！结果已保存到 result.csv")
for k, v in result.items():
    print(f"{k} : {v}")
