import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from logic.products import get_product_category_pairs

@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Фикстура для создания SparkSession для тестов."""
    return SparkSession.builder \
        .master("local[*]") \
        .appName("test-session") \
        .getOrCreate()

def test_get_product_category_pairs(spark: SparkSession):
    # 1. Подготовка тестовых данных
    products_schema = StructType([
        StructField("product_id", IntegerType(), False),
        StructField("product_name", StringType(), False),
    ])
    products_data = [
        (1, "Ноутбук"),
        (2, "Мышь"),
        (3, "Клавиатура"),
        (4, "Монитор"), # Продукт без категории
    ]
    products_df = spark.createDataFrame(products_data, products_schema)

    categories_schema = StructType([
        StructField("category_id", IntegerType(), False),
        StructField("category_name", StringType(), False),
    ])
    categories_data = [
        (101, "Электроника"),
        (102, "Компьютеры"),
        (103, "Периферия"),
        (104, "Гаджеты"), # Категория без продуктов
    ]
    categories_df = spark.createDataFrame(categories_data, categories_schema)

    product_category_schema = StructType([
        StructField("product_id", IntegerType(), False),
        StructField("category_id", IntegerType(), False),
    ])
    product_category_data = [
        (1, 101),
        (1, 102), # Ноутбук в двух категориях
        (2, 101),
        (2, 103),
        (3, 103),
    ]
    product_category_df = spark.createDataFrame(product_category_data, product_category_schema)

    # 2. Вызов тестируемой функции
    result_df = get_product_category_pairs(products_df, categories_df, product_category_df)

    # 3. Определение ожидаемого результата
    expected_data = [
        ("Ноутбук", "Электроника"),
        ("Ноутбук", "Компьютеры"),
        ("Мышь", "Электроника"),
        ("Мышь", "Периферия"),
        ("Клавиатура", "Периферия"),
        ("Монитор", None), # Продукт без категории должен присутствовать с null
    ]
    
    # Собираем и сортируем результаты для стабильного сравнения
    result_list = sorted([tuple(row) for row in result_df.collect()], key=lambda x: (x[0], str(x[1])))
    expected_list = sorted(expected_data, key=lambda x: (x[0], str(x[1])))

    # 4. Проверка
    assert result_list == expected_list
    assert result_df.columns == ["product_name", "category_name"]