from pyspark.sql import DataFrame
import pyspark.sql.functions as F

def get_product_category_pairs(
    products_df: DataFrame,
    categories_df: DataFrame,
    product_category_df: DataFrame
) -> DataFrame:
    """
    Возвращает DataFrame со всеми парами «Имя продукта – Имя категории»
    и именами всех продуктов, у которых нет категорий.

    Логика основана на двух последовательных LEFT JOIN:
    1. Продукты соединяются со связующей таблицей, чтобы найти все продукты,
       даже те, у которых нет связей.
    2. Результат соединяется с таблицей категорий, чтобы получить имена категорий.
       Если у продукта не было связи, то и категории не будет (значение будет null).

    :param products_df: DataFrame с продуктами (ожидаемые колонки: 'product_id', 'product_name')
    :param categories_df: DataFrame с категориями (ожидаемые колонки: 'category_id', 'category_name')
    :param product_category_df: Связующий DataFrame (ожидаемые колонки: 'product_id', 'category_id')
    :return: DataFrame с двумя колонками: 'product_name', 'category_name'
    """
    
    result_df = products_df.alias("p") \
        .join(product_category_df.alias("pc"), on="product_id", how="left") \
        .join(categories_df.alias("c"), on="category_id", how="left") \
        .select(
            F.col("p.product_name"),
            F.col("c.category_name")
        )

    return result_df