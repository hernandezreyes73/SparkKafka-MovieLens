from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc

def main():
    spark = SparkSession.builder         .appName("MovieLens Batch Processing")         .getOrCreate()

    # Ajusta la ruta donde descomprimiste ml-1m
    ratings_path = "data/ml-1m/ratings.dat"
    movies_path = "data/ml-1m/movies.dat"
    users_path = "data/ml-1m/users.dat"

    # Lectura de ratings (formato userId::movieId::rating::timestamp)
    ratings = spark.read.option("sep", "::").option("inferSchema", True).csv(ratings_path)
    ratings = ratings.toDF("userId", "movieId", "rating", "timestamp")

    movies = spark.read.option("sep", "::").option("inferSchema", True).csv(movies_path)
    movies = movies.toDF("movieId", "title", "genres")

    users = spark.read.option("sep", "::").option("inferSchema", True).csv(users_path)
    users = users.toDF("userId", "gender", "age", "occupation", "zip")

    # Estadísticas básicas
    total_ratings = ratings.count()
    avg_rating = ratings.agg(avg("rating")).collect()[0][0]

    print(f"Total ratings: {total_ratings}")
    print(f"Average rating: {avg_rating:.4f}")

    # Películas con más calificaciones
    movie_counts = ratings.groupBy("movieId").agg(count("*").alias("num_ratings")).orderBy(desc("num_ratings"))
    top_movies = movie_counts.join(movies, on="movieId").select("movieId", "title", "num_ratings")
    top_movies.show(10, truncate=False)

    # Guardar resultados resumidos
    out_dir = "output/batch_summary"
    top_movies.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out_dir}/top_movies")
    ratings.groupBy("movieId").agg(avg("rating").alias("avg_rating")).coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out_dir}/avg_ratings")

    spark.stop()

if __name__ == '__main__':
    main()
