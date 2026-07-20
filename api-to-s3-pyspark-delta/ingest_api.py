import json
import boto3
import requests
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()

def run_weather_ingestion():
    # Open-Meteo URL targeting Jaipur coordinates (Lat: 26.9124, Long: 75.7873)
    # Fetching both current conditions and daily forecast fields for rich metrics
 
    base_url = "https://api.open-meteo.com/v1/forecast"
    weather_params = {
        "latitude": 26.9124,
        "longitude": 75.7873,
        "current": "temperature_2m,relative_humidity_2m,apparent_temperature,wind_speed_10m",
        "timezone": "Asia/Kolkata"
    }
    print("Fetching live weather metrics for Jaipur...")
    response = requests.get(base_url, params=weather_params)
    response.raise_for_status()
    raw_payload = response.json()

    # Initialize AWS S3 client
    s3 = boto3.client('s3')
    bucket_name = "weather-data-lake-bucket"  
    
    # Chronological partition paths inside Bronze layer
    now = datetime.utcnow()
    s3_key = f"bronze/year={now.year}/month={now.month:02d}/day={now.day:02d}/jaipur_weather_{now.strftime('%H%M%S')}.json"

    # Stream the raw JSON object to S3
    s3.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=json.dumps(raw_payload)
    )
    print(f"Successfully landed raw weather data at: s3://{bucket_name}/{s3_key}")

if __name__ == "__main__":
    run_weather_ingestion()