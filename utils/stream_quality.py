from pyspark.sql import functions as F

REQUIRED_FIELDS = ("entity_id", "gtfs_mode")


def is_valid_message(struct_col: str = "r"):
    cond = F.col(struct_col).isNotNull()
    for field in REQUIRED_FIELDS:
        cond = cond & F.col(f"{struct_col}.{field}").isNotNull()
    return F.coalesce(cond, F.lit(False))