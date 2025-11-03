import pandas as pd
import folium
from folium.plugins import MarkerCluster
import os
import branca.colormap as cm

FILTER_MONTH = 6 
INPUT_PATH = "/tmp/data"
OUTPUT_FILE = "/tmp/output"
OUTPUT_HTML = f"{OUTPUT_FILE}/ghi_{FILTER_MONTH}_clustered_colored.html"

def load_data(path):
    all_files = [os.path.join(path, f) for f in os.listdir(path) if f.endswith('.csv')]
    df_list = [pd.read_csv(f) for f in all_files]
    if not df_list:
        return pd.DataFrame()
    df = pd.concat(df_list, ignore_index=True)
    df['event_time'] = pd.to_datetime(df['event_time'])
    return df

df = load_data(INPUT_PATH)
if df.empty:
    print("No data to plot.")
    exit()

#Filter Month
df = df[df['event_time'].dt.month == FILTER_MONTH]

df['Latitude_round'] = df['Latitude'].round(2)
df['Longitude_round'] = df['Longitude'].round(2)
df_agg = df.groupby(['Latitude_round', 'Longitude_round']).agg({'predicted_GHI':'mean'}).reset_index()

min_ghi, max_ghi = df_agg['predicted_GHI'].min(), df_agg['predicted_GHI'].max()
colormap = cm.LinearColormap(['blue', 'yellow', 'red'], vmin=min_ghi, vmax=max_ghi)
colormap.caption = "Predicted GHI"

center_lat, center_lon = df_agg['Latitude_round'].mean(), df_agg['Longitude_round'].mean()
m = folium.Map(location=[center_lat, center_lon], zoom_start=5, tiles="CartoDB positron")
colormap.add_to(m)

marker_cluster = MarkerCluster().add_to(m)

for _, row in df_agg.iterrows():
    ghi = row['predicted_GHI']
    folium.CircleMarker(
        location=[row['Latitude_round'], row['Longitude_round']],
        radius=5,
        color=colormap(ghi),
        fill=True,
        fill_color=colormap(ghi),
        fill_opacity=0.7,
        popup=f"Predicted GHI: {ghi}"
    ).add_to(marker_cluster)

os.makedirs(OUTPUT_FILE, exist_ok=True)
m.save(OUTPUT_HTML)
print(f"Clustered map with colored markers saved to {OUTPUT_HTML}")