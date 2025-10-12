# config.py
KAFKA_BROKER = "localhost:9092"   # ou "localhost:9092" si tu testes local sans compose
KAFKA_TOPIC = "biopharma-production"

ELASTICSEARCH_HOST = "http://elasticsearch:9200"  # ou http://localhost:9200
ES_INDEX_RAW = "biopharma_live"
ES_INDEX_KPIS = "biopharma_kpis"

# seuils pour détection d'anomalies (exemples)
TEMP_MIN = 18.0
TEMP_MAX = 30.0
PH_MIN = 6.5
PH_MAX = 7.8
CONTAM_THRESHOLD = 0.05  # 5% contamination -> alerte