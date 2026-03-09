from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, to_date
from pyspark.sql.types import StringType, IntegerType

def main():
    '''
    Function to transform extracted raw data into clean data and exported into clean CSV.

    Steps:
    1. Cast into the correct data type
    2. Create a unique column of 'Transaction ID'
    3. Rename columns
    4. Reorder columns
    5. Export clean CSV
    '''

    # Initialize spark session
    spark = SparkSession.builder.getOrCreate()

    # Read raw data with PySpark
    df = spark.read.csv('/opt/airflow/data/raw', header=True, inferSchema=True)

    # Data type conversion
    df = df.withColumn('Order Date', to_date(col('Order Date'), 'dd-MM-yy')) \
        .withColumn('Row ID', col('Row ID').cast(StringType())) \
        .withColumn('Postal Code', col('Postal Code').cast(StringType()))

    # Create a unique transaction ID column
    df = df.withColumn('Transaction ID', concat_ws('_', col('Order ID'), col('Row ID')))

    # Rename columns
    df = df.withColumnRenamed('Order Date', 'order_date') \
        .withColumnRenamed('Row ID', 'row_id') \
        .withColumnRenamed('Order ID', 'order_id') \
        .withColumnRenamed('Ship Mode', 'ship_mode') \
        .withColumnRenamed('Customer ID', 'customer_id') \
        .withColumnRenamed('Segment', 'segment') \
        .withColumnRenamed('Country', 'country') \
        .withColumnRenamed('City', 'city') \
        .withColumnRenamed('State', 'state') \
        .withColumnRenamed('Postal Code', 'postal_code') \
        .withColumnRenamed('Region', 'region') \
        .withColumnRenamed('Product ID', 'product_id') \
        .withColumnRenamed('Category', 'category') \
        .withColumnRenamed('Sub-Category', 'sub_category') \
        .withColumnRenamed('Product Name', 'product_name') \
        .withColumnRenamed('Sales', 'sales') \
        .withColumnRenamed('Quantity', 'quantity') \
        .withColumnRenamed('Discount', 'discount') \
        .withColumnRenamed('Profit', 'profit') \
        .withColumnRenamed('Transaction ID', 'transaction_id')

    # Reorder columns
    df = df.select('transaction_id', 'row_id', 'order_id', 'order_date', 'ship_mode', 'customer_id', 'segment', 'country', 'city', 'state', 'postal_code', 'region', 'product_id', 'category', 'sub_category', 'product_name', 'sales', 'quantity', 'discount', 'profit')

    # Export clean data
    df.write.csv('/opt/airflow/data/clean', header=True, mode='overwrite')


if __name__ == '__main__':
    main()