"""Lakehouse de preços de combustíveis (ANP + IBGE + BCB).

O pacote é deliberadamente agnóstico de ambiente: as transformações recebem e devolvem
DataFrames e rodam igual no Databricks (Delta, serverless) e num Spark local (CI).
Toda a parte de I/O fica isolada em ``combustiveis.io``.
"""

__version__ = "1.0.0"
