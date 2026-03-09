from pyspark.sql import SparkSession
import kagglehub
import os

def main():
    '''
    Function to extract raw data from Kaggle and export as CSV.

    Steps:
    1. Download dataset from KaggleHub
    2. Read CSV with PySpark
    3. Export raw CSV
    '''

    # Initialize spark session
    spark = SparkSession.builder.getOrCreate()

    # Download dataset from KaggleHub
    path = kagglehub.dataset_download('ammaraahmad/us-ecommerce-record-2020')

    # Define CSV filepath
    csv = os.path.join(path, 'US  E-commerce records 2020.csv')

    # Read CSV with PySpark
    df = spark.read.csv(csv, header=True, inferSchema=True, quote='"', escape='"', multiLine=True)

    # Export raw data
    df.write.csv('/opt/airflow/data/raw', header=True, mode='overwrite')


if __name__ == '__main__':
    main()