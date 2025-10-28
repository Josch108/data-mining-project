# utils/mongo_utils.py
from pymongo import MongoClient

def get_mongo():
    client = MongoClient("mongodb://localhost:27017")
    return client.streaming_project  # base de datos streaming_project
