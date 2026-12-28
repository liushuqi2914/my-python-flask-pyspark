
from src.common.spark_session import get_spark


def main():
    spark = get_spark()
    try:
        print(spark.range(10).count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
