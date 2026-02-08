
import pandas as pd
from pathlib import Path

AGGREGATED_DATA_DIR = Path(r"C:\Users\Mian\Desktop\DS Assignment 1\DataScienceAssignment1\DataScienceAssignment1\assignment01\data\processed\aggregated")

# 1. Revenue & Tip Correlation
eco_df = pd.read_csv(AGGREGATED_DATA_DIR / "tip_vs_surcharge.csv")
vol_df = pd.read_csv(AGGREGATED_DATA_DIR / "yellow_green_volume.csv")

df_2025 = eco_df[eco_df['year'] == 2025]
total_2025_trips = vol_df[vol_df['year'] == 2025]['count'].sum()
avg_surcharge_2025 = df_2025['avg_surcharge'].mean()
revenue = total_2025_trips * avg_surcharge_2025

tip_corr = df_2025['avg_tip_pct'].corr(df_2025['avg_surcharge'])

# 2. Rain Elasticity
weather_df = pd.read_csv(AGGREGATED_DATA_DIR / "weather_elasticity.csv")
rain_corr = weather_df['total_trips'].corr(weather_df['precipitation'])

print(f"--- VERIFICATION RESULTS ---")
print(f"Total 2025 Trips: {total_2025_trips}")
print(f"Avg Surcharge 2025: {avg_surcharge_2025}")
print(f"Calculated Revenue: ${revenue:,.2f}")
print(f"Tip vs Surcharge Correlation (2025): {tip_corr:.4f}")
print(f"Rain Elasticity (2025): {rain_corr:.4f}")
