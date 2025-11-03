from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.ml.feature import VectorAssembler, StandardScaler, Imputer
from pyspark.ml.regression import GBTRegressor
from pyspark.ml import Pipeline
from pyspark.sql.types import StructType, StructField, StringType, FloatType
from pyspark.sql.functions import split, col, lit
import os
import csv

solar_schema = StructType([
    StructField("Year", StringType(), True),
    StructField("Month", StringType(), True),
    StructField("Day", StringType(), True),
    StructField("Hour", StringType(), True),
    StructField("Minute", StringType(), True),
    StructField("Temperature", StringType(), True), 
    StructField("DHI", StringType(), True),
    StructField("DNI", StringType(), True),
    StructField("GHI", StringType(), True),
    StructField("Solar Zenith Angle", StringType(), True),
    StructField("Wind Speed", StringType(), True),
    StructField("Wind Direction", StringType(), True),
    StructField("Dew Point", StringType(), True),
])

OUTPUT_DIR = "/tmp/solar_gbt_model"

def load_data(spark: SparkSession, directory_path: str, schema):
    csv_files = []
    for root, dirs, files in os.walk(directory_path):
        for filename in files:
            if filename.endswith('.csv'):
                file_path = os.path.join(root, filename)
                csv_files.append(file_path)

    if not csv_files:
        print(f"FATAL: Nema pronađenih CSV datoteka u direktorijumu: {directory_path}")
        return None
        
    print(f"INFO: Pronađene datoteke: {len(csv_files)} CSV-a.")
    combined_df = None
    for file_path in sorted(csv_files): 
        filename = os.path.basename(file_path)
        print(f"INFO: Obrada datoteke: {filename}")
        try:
            data_rows = []
            with open(file_path, mode='r', newline='', encoding='utf-8') as file:
                
                csv_reader = csv.reader(file)
                next(csv_reader) 
                next(csv_reader) 
                header = next(csv_reader)
                for row in csv_reader:
                    data_rows.append(tuple(row))
            temp_df = spark.createDataFrame(data_rows, header)
            current_df = spark.createDataFrame(data_rows, schema)

            current_df = current_df.withColumn("source_file", lit(filename))
            
            if combined_df is None:
                combined_df = current_df
            else:
                combined_df = combined_df.unionByName(current_df)

        except Exception as e:
            print(f"ERROR: Greška pri čitanju/spajanju datoteke {filename}: {e}")
            continue

    if combined_df is not None:
        print(f"\nINFO: Iterativno spajanje završeno. Ukupno redova: {combined_df.count()}")
        return combined_df


    return None
    
if __name__ == "__main__":

    spark = (SparkSession
             .builder
             .appName("SolarEnergyModelTraining") 
             .getOrCreate())
    
    # učitavanje training skupa
    data = load_data(spark, "/data", solar_schema)

    cast_df = (data
            .withColumn("Temperature", col("Temperature").cast(FloatType()))
            .withColumn("Wind Speed", col("Wind Speed").cast(FloatType()))
            .withColumn("DHI", col("DHI").cast(FloatType()))
            .withColumn("DNI", col("DNI").cast(FloatType()))
            .withColumn("GHI", col("GHI").cast(FloatType()))
            .withColumn("Solar Zenith Angle", col("Solar Zenith Angle").cast(FloatType()))
            .withColumn("Wind Speed", col("Wind Speed").cast(FloatType()))
            .withColumn("Wind Direction", col("Wind Direction").cast(FloatType()))
            .withColumn("Dew Point", col("Dew Point").cast(FloatType()))
            .withColumn("Hour", col("Hour").cast(FloatType()))
            )

    coords_df = cast_df.withColumn("filename_parts", split(col("source_file"), "_"))
    coords_df = (coords_df
        .withColumn("Latitude", col("filename_parts").getItem(1).cast(FloatType()))
        .withColumn("Longitude", col("filename_parts").getItem(2).cast(FloatType()))
        .drop("filename_parts")
        .drop("source_file")
    )

    final_df=coords_df

    # prikaz dobijenih podataka
    final_df.limit(3).show(truncate=False)

    # preprocesiranje
    label_col = "GHI"
    feature_cols = [col for col in final_df.columns if col != label_col and col not in ["Year", "Month", "Day", "Minute"]]
    imputer = Imputer(inputCols=feature_cols, outputCols=feature_cols, strategy="mean")
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="rawFeatures")
    scaler = StandardScaler(inputCol="rawFeatures", outputCol="features", withStd=True, withMean=False)

    #regresija
    gbt = GBTRegressor(featuresCol="features", labelCol=label_col, maxIter=10) 
    pipeline = Pipeline(stages=[imputer, assembler, scaler, gbt])

    # treniranje
    model = pipeline.fit(final_df)

    try:
        model.write().overwrite().save(OUTPUT_DIR)
        print(f"INFO: Model uspešno sačuvan u {OUTPUT_DIR}")

    except Exception as e:
        print(f"GREŠKA PRI SNIMANJU MODELA: {e}")

    spark.stop()
