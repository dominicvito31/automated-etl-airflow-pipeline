from pyspark.sql import SparkSession
from pymongo import MongoClient
import pandas as pd

def main():
    '''
    Function to load clean data into MongoDB database.

    Steps:
    1. Read clean CSV with PySpark
    2. Convert Spark DataFrame to Pandas DataFrame
    3. Convert date column to datetime for MongoDB compatibility
    4. Convert DataFrame to dictionary
    5. Load data into MongoDB database
    '''

    # Initialize spark session
    spark = SparkSession.builder.getOrCreate()

    # Read clean data with PySpark
    df = spark.read.csv('/opt/airflow/data/clean', header=True, inferSchema=True)

    # Convert to Pandas
    df = df.toPandas()

    # Convert date column to datetime
    df['order_date'] = pd.to_datetime(df['order_date'])

    # Convert DataFrame to dictionary
    data_dict = df.to_dict('records')

    # MongoDB connection
    client = MongoClient('mongodb_connection_string')

    # Load into MongoDB database and collection
    client['database']['ecommerce'].insert_many(data_dict)


if __name__ == '__main__':
    main()