"""Polygon.io (Massive) flat files to clean, queryable Parquet.

    from polygon_flatfiles import s3, stocks, options

Modules:
    s3        file keys, the S3 client, safe downloads
    stocks    stock trades and quotes -> Parquet with DuckDB
    options   OPRA options trades -> one sorted Parquet tape per session with PyArrow
    calendar  NYSE trading days and early closes, standard library only
    atomic    crash-safe Parquet / JSON writes and manifests
"""
__version__ = '0.1.0'
