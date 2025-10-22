from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc

def main():
    spark = SparkSession.builder.appName("EDA MovieLens").getOrCreate()

    ratings_path = "data/ml-1m/ratings.dat"
    movies_path = "data/ml-1m/movies.dat"

    ratings = spark.read.option("sep", "::").option("inferSchema", True).csv(ratings_path).toDF("userId", "movieId", "rating", "timestamp")
    movies = spark.read.option("sep", "::").option("inferSchema", True).csv(movies_path).toDF("movieId", "title", "genres")

    # Distribución de ratings
    ratings.groupBy("rating").count().orderBy("rating").show()

    # Rating por género (join movies)
    movies_expanded = movies.select("movieId", "title", "genres")
    # Nota: para análisis por género se requeriría explotar la columna genres (pipe-separated). Aquí mostramos join simple.
    rating_stats = ratings.groupBy("movieId").agg(count("*").alias("num_ratings"), avg("rating").alias("avg_rating"))
    rating_stats_join = rating_stats.join(movies_expanded, on="movieId").orderBy(desc("num_ratings"))
    rating_stats_join.show(20, truncate=False)

    # Guardar resultados EDA
    out_dir = "output/eda"
    rating_stats_join.coalesce(1).write.mode("overwrite").option("header", True).csv(out_dir)

    spark.stop()

if __name__ == '__main__':
    main()
