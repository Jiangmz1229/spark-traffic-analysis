import random
import datetime
import csv

f = open("dataset/traffic.csv","w",encoding="utf-8")
w = csv.writer(f)
w.writerow(["car","sensor","road","speed","time","is_jam"])

t = datetime.datetime.now()
for i in range(100000):
    car = f"京{random.randint(10000,99999)}"
    sensor = f"sensor_{random.randint(1,10)}"
    road = f"road_{random.randint(1,5)}"
    speed = random.randint(10,80)
    is_jam = 1 if speed < 20 else 0
    w.writerow([car, sensor, road, speed, t.strftime("%Y-%m-%d %H:%M:%S"), is_jam])
    t += datetime.timedelta(seconds=2)
f.close()
print("生成完成")
