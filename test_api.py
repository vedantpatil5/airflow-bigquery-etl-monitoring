import requests
import pandas as pd

url = "https://archive-api.open-meteo.com/v1/archive?latitude=18.5204&longitude=73.8567&start_date=2026-10-20&end_date=2026-10-22&daily=temperature_2m_mean,temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max&timezone=Asia%2FKolkata"

response = requests.get(url)

data = response.json()

daily_data = data["daily"]

df = pd.DataFrame(daily_data)

print(df)

print("\nDataset Shape:")
print(df.shape)

print("\nMissing Values:")
print(df.isnull().sum())

print("\nDuplicate Records:")
print(df.duplicated().sum())

print("\nData Types:")
print(df.dtypes)

df["time"] = pd.to_datetime(df["time"])

print("\nUpdated Data Types:")
print(df.dtypes)

df.to_csv("weather_staging.csv", index=False)

print("CSV file created successfully!")