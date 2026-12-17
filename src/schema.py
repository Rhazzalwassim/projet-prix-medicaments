"""Schéma explicite des 12 colonnes du référentiel CNOPS (utilisé en batch et en streaming)."""
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

MEDICAMENTS_SCHEMA = StructType([
    StructField("CODE", LongType(), True),            # code EAN 13 chiffres (identifiant, pas une feature)
    StructField("NOM", StringType(), True),           # nom commercial (+ dosage souvent)
    StructField("DCI1", StringType(), True),          # dénomination commune internationale ("A / B" si association)
    StructField("DOSAGE1", StringType(), True),       # dosage texte ("500", "875 / 125", "1,5")
    StructField("UNITE_DOSAGE1", StringType(), True), # MG, G, µG, %, UI, "MG / MG"...
    StructField("FORME", StringType(), True),         # forme galénique (182 valeurs)
    StructField("PRESENTATION", StringType(), True),  # conditionnement ("1 BOITE 30 COMPRIME")
    StructField("PPV", DoubleType(), True),           # prix public de vente (CIBLE)
    StructField("PH", DoubleType(), True),            # prix hospitalier (fuite -> exclu des features)
    StructField("PRIX_BR", DoubleType(), True),       # base de remboursement (fuite -> exclu)
    StructField("PRINCEPS_GENERIQUE", StringType(), True),  # P / G
    StructField("TAUX_REMBOURSEMENT", StringType(), True),  # "70%" / "0%"
])

# Options de lecture du CSV produit par scripts/download_data.py
CSV_OPTIONS = {"header": "true", "sep": ";", "encoding": "UTF-8", "quote": '"', "escape": '"'}
