
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CityRide_RDD_Exercise")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext

# Small sample of taxi trip distances
trip_distances = [2.5, 4.0, 1.2, 8.5, 3.0, 6.2, 0.8, 5.0]

# Create an RDD
distance_rdd = sc.parallelize(trip_distances)

# Transformation: retain trips above 3 miles
filtered_rdd = distance_rdd.filter(lambda x: x > 3)

# Transformation: convert miles into kilometers
km_rdd = filtered_rdd.map(lambda x: round(x * 1.60934, 2))

# Action: collect results
results = km_rdd.collect()

# Action: count qualifying trips
trip_count = km_rdd.count()

print("Original trip distances:", trip_distances)
print("Distances above 3 miles:", filtered_rdd.collect())
print("Converted distances in KM:", results)
print("Number of qualifying trips:", trip_count)

spark.stop()
