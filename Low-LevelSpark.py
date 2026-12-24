import os
import tempfile
from operator import add
from pyspark.sql import SparkSession

# ==========================================
# ชุดที่ 1: สร้าง SparkSession (หน้า 6)
# ==========================================
spark = SparkSession.builder.appName("LowLevelSpark").getOrCreate()
print("1. SparkSession:", spark)

# ==========================================
# ชุดที่ 2: สร้าง RDD จาก Collection และไฟล์ CSV (หน้า 14)
# ==========================================
alphabet = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']
rdd_alpha = spark.sparkContext.parallelize(alphabet, 4)
print("2.1 Number of partitions (alphabet):", rdd_alpha.getNumPartitions())

# ตรวจสอบว่ามีไฟล์ fb_live_thailand.csv หรือไม่ก่อนรันชุดที่ 2.2 - 7
csv_file = 'fb_live_thailand.csv'
if os.path.exists(csv_file):
    rdd2 = spark.sparkContext.textFile(csv_file, 5)
    print("2.2 Number of partitions (CSV):", rdd2.getNumPartitions())

    # ชุดที่ 3: distinct() และ filter() (หน้า 16)
    count_distinct = rdd2.distinct().count()
    print("3.1 Number of distinct records:", count_distinct)

    filter_rdd = rdd2.filter(lambda x: len(x.split(',')) > 1 and x.split(',')[1] == 'link').collect()
    print("3.2 Filter 'link' count:", len(filter_rdd))

    # ชุดที่ 4: flatMap() และ map() (หน้า 17)
    flatmap = rdd2.flatMap(lambda x: x.split(','))
    pair = flatmap.map(lambda x: (x, 1))
    take_pair = pair.take(200)
    print("4. flatMap & map (photo/video):")
    for f in take_pair:
        if str(f[0]) == 'photo' or str(f[0]) == 'video':
            print(str(f[0]), str(f[1]))

    # ชุดที่ 5: sortByKey() (หน้า 18)
    sort_data_key = pair.sortByKey().take(10)
    print("5. sortByKey (top 10):")
    for f in sort_data_key:
        print(str(f[0]), str(f[1]))

    # ชุดที่ 6: sortBy() (หน้า 19)
    sort_data = pair.sortBy(lambda x: x, False, 5).take(10)
    print("6. sortBy descending (top 10):")
    for f in sort_data:
        print(str(f[0]), str(f[1]))

    # ชุดที่ 7: reduceByKey() (หน้า 20)
    reduce_key = pair.reduceByKey(lambda x, y: x + y)
    print("7. reduceByKey (top 10):", reduce_key.take(10))
else:
    print(f"\n[ข้ามชุดที่ 2.2 - 7] ไม่พบไฟล์ '{csv_file}' ในโฟลเดอร์นี้")

# ==========================================
# ข้อมูลชุดตัวอย่างสำหรับชุดที่ 8 - 19
# ==========================================
alphabet_kv = [('a', 1), ('b', 2), ('c', 3), ('a', 1), ('b', 2)]
rdd_kv_4 = spark.sparkContext.parallelize(alphabet_kv, 4)
rdd_kv = spark.sparkContext.parallelize(alphabet_kv)

# ชุดที่ 8: aggregateByKey() (หน้า 21)
zero_val = (0, 0)
par_agg = lambda x, y: (x[0] + y, x[1] + 1)
allpar_agg = lambda x, y: (x[0] + y[0], x[1] + y[1])
agg = rdd_kv_4.aggregateByKey(zero_val, par_agg, allpar_agg).take(10)
print("\n8. aggregateByKey:", agg)

# ชุดที่ 9: foldByKey() (หน้า 22)
fold = sorted(rdd_kv_4.foldByKey(0, add).collect())
print("9. foldByKey:", fold)

# ชุดที่ 10: combineByKey() (หน้า 23)
def tolist(x):
    return [x]

def append(x, y):
    x.append(y)
    return x

def extend(x, y):
    x.extend(y)
    return x

combine = sorted(rdd_kv_4.combineByKey(tolist, append, extend).take(10))
print("10. combineByKey:", combine)

# ชุดที่ 11: groupByKey() (หน้า 24)
group1 = sorted(rdd_kv_4.groupByKey().mapValues(len).take(10))
print("11.1 groupByKey (len):", group1)

group2 = sorted(rdd_kv_4.groupByKey().mapValues(list).take(10))
print("11.2 groupByKey (list):", group2)

# ชุดที่ 12: join(), leftOuterJoin(), rightOuterJoin() (หน้า 25)
alphabet1 = [('a', 1), ('b', 2), ('c', 3)]
rdd1 = spark.sparkContext.parallelize(alphabet1)
alphabet2 = [('a', 1), ('b', 2), ('a', 1), ('b', 2)]
rdd2_join = spark.sparkContext.parallelize(alphabet2)

print("12.1 join:", rdd1.join(rdd2_join).collect())
print("12.2 leftOuterJoin:", rdd1.leftOuterJoin(rdd2_join).collect())
print("12.3 rightOuterJoin:", rdd1.rightOuterJoin(rdd2_join).collect())

# ชุดที่ 13: countByKey() (หน้า 26)
print("13. countByKey:", rdd_kv.countByKey())

# ชุดที่ 14: countByValue() (หน้า 27)
print("14. countByValue:", rdd_kv.countByValue())

# ชุดที่ 15: collectAsMap() (หน้า 28)
print("15. collectAsMap:", rdd_kv.collectAsMap())

# ชุดที่ 16: lookup() (หน้า 29)
print("16. lookup('a'):", rdd_kv.lookup('a'))

# ชุดที่ 17: first() (หน้า 30)
print("17. first:", rdd_kv.first())

# ชุดที่ 18: max() และ min() (หน้า 31)
print("18.1 max:", rdd_kv.max())
print("18.2 min:", rdd_kv.min())

# ชุดที่ 19: saveAsTextFile() (หน้า 32)
with tempfile.TemporaryDirectory() as data:
    folder = os.path.join(data, "textfile")
    rdd_kv.saveAsTextFile(folder)
    print("19. saveAsTextFile saved successfully to:", folder)

# ปิด SparkSession เมื่อรันจบ
spark.stop()