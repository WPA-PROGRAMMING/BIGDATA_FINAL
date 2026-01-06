Análisis Espacio-Temporal de Tornados con PySpark

Este proyecto presenta un análisis espacio-temporal de eventos históricos de tornados en Estados Unidos utilizando tecnologías Big Data. Se emplea PySpark para el procesamiento distribuido de grandes volúmenes de datos, técnicas de clustering para identificar regiones geográficas con patrones similares y herramientas de visualización para el análisis temporal y espacial de los resultados.


Objetivo del Proyecto

Analizar grandes volúmenes de datos históricos de tornados con el fin de:
 Identificar **patrones espaciales** y zonas de alta concentración (hotspots).
 Analizar **tendencias temporales** a lo largo de los años.
 Agrupar eventos geográficos mediante **clustering no supervisado**.
 Generar **visualizaciones estáticas e interactivas**, incluyendo mapas y animaciones temporales.



Dataset

Los datos utilizados provienen de la **NOAA – National Centers for Environmental Information (NCEI):

 https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles

### Características del dataset:
- Archivos CSV comprimidos (`.csv.gz`)
- Más de **1.5 millones de registros**
- Registros históricos desde **1980 hasta 2025**
- Variables principales:
  - `LATITUDE`
  - `LONGITUDE`
  - `YEARMONTH` (YYYYMM)


Flujo de Trabajo

1. Ingesta de datos
   - Lectura de múltiples archivos CSV comprimidos con PySpark.
2. Limpieza e ingeniería de variables**
   - Eliminación de valores nulos.
   - Separación de `YEARMONTH` en `YEAR` y `MONTH`.
3. Almacenamiento
   - Persistencia en formato **Parquet** para optimizar lecturas y evitar reprocesamientos.
4. Clustering espacial
   - Aplicación de K-Means (k=5) usando latitud y longitud.
5. Análisis temporal
   - Tendencias por año y por cluster.
6. Visualización
   - Gráficas temporales con Matplotlib.
   - Mapas interactivos y animaciones con Folium.

Modelo de Machine Learning

- Algoritmo: K-Means Clustering (Spark MLlib)
- Variables de entrada: Latitud y Longitud
- Número de clusters: 5
- Tipo: No supervisado

Interpretación de clusters:
- Cluster 0 -> Valle del Mississippi / Tennessee–Kentucky
- Cluster 1 -> Costa Este (Virginia / Mid-Atlantic)
- Cluster 2 -> Hawái (outlier geográfico)
- Cluster 3 -> Nevada / Oeste desértico
- Cluster 4 -> Tornado Alley (Kansas, Oklahoma)

Resultados

- Se identificaron **zonas geográficas con alta concentración de tornados**.
- El análisis temporal mostró una **variación interanual significativa**.
- Tornado Alley presenta consistentemente la mayor actividad.
- Las animaciones temporales permiten visualizar la evolución espacial de los eventos a lo largo del tiempo.



Visualizaciones Generadas

- Tendencia temporal de tornados por año.
- Tendencias temporales por cluster.
- Mapas interactivos de hotspots geográficos.
- Animaciones temporales globales y por cluster.

Los resultados se exportan en formato:
- CSV
- Parquet
- HTML (mapas y animaciones)

Requisitos

- Python 3.8+
- Apache Spark
- PySpark
- pandas
- matplotlib
- folium



Ejecución del Proyecto

1. Colocar los archivos `.csv.gz` del dataset en la carpeta correspondiente.
2. Ejecutar el script de ingesta y limpieza.
3. Generar el Parquet limpio.
4. Entrenar el modelo K-Means.
5. Generar visualizaciones y mapas interactivos.



Conclusiones

PySpark demostró ser una herramienta eficiente y escalable para el análisis de grandes volúmenes de datos meteorológicos. El uso de formato Parquet optimizó el flujo de trabajo, y el clustering espacial permitió identificar regiones con patrones bien definidos de ocurrencia de tornados. Las visualizaciones espaciales y temporales facilitaron la interpretación de los resultados.

Trabajo Futuro

- Incorporar variables climáticas adicionales (temperatura, presión, humedad).
- Aplicar modelos supervisados para predicción de tornados.
- Evaluar métricas avanzadas de clustering (Silhouette Score).
- Integrar el sistema en dashboards interactivos en tiempo real.

---
Flujo 

Flujo 

pyspark

leemos los CSV

df_raw = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("/home/dulce/Documentos/tornados/*.csv.gz")

verificamos 

df_raw.printSchema()
df_raw.show(5)

Seleccionamos las columnas clave 

df = df_raw.select(
    "LATITUDE",
    "LONGITUDE",
    "YEARMONTH"
).dropna(subset=["LATITUDE", "LONGITUDE", "YEARMONTH"])

verificamos 

df.show(5)
df.count()

separamos el mes y año de la columna 

from pyspark.sql.functions import col, substring

df = df.withColumn("YEARMONTH_STR", col("YEARMONTH").cast("string")) \
       .withColumn("YEAR", substring("YEARMONTH_STR", 1, 4).cast("int")) \
       .withColumn("MONTH", substring("YEARMONTH_STR", 5, 2).cast("int"))

verificamos 

df.select("YEARMONTH", "YEAR", "MONTH").show(10)


ahora si guardamos el parquet limpio  para no tener problemas mas adelante con la perdida de datos :c

df.write \
  .mode("overwrite") \
  .parquet("/home/dulce/Documentos/tornados_clean_parquet")

spark.read.parquet("/home/dulce/Documentos/tornados_clean_parquet").count()

entrenamiento , cargamos el paquete limpio 

df = spark.read.parquet("/home/dulce/Documentos/tornados_clean_parquet")
df.printSchema()
df.show(5)

cargamos los features para el kmeans 

from pyspark.ml.feature import VectorAssembler

assembler = VectorAssembler(
    inputCols=["LATITUDE", "LONGITUDE"],
    outputCol="features"
)

df_vec = assembler.transform(df)


entrenamos 

from pyspark.ml.clustering import KMeans

kmeans = KMeans(
    k=5,
    seed=42,
    featuresCol="features",
    predictionCol="cluster"
)

model = kmeans.fit(df_vec)

asignamos los clusters 

df_clustered = model.transform(df_vec)
df_clustered.select("LATITUDE", "LONGITUDE", "cluster").show(5)

guardamos los resultados en parquet 

df_clustered.write \
    .mode("overwrite") \
    .parquet("/home/dulce/Documentos/tornados_clustered_parquet")


y ya con esto se supone que tenemos para hacer las tendencias por año , hotspost geograficos , animaciones y los mapas 


***************************************************

centroids = model.clusterCenters()

for i, c in enumerate(centroids):
    print(f"Cluster {i}: Lat {c[0]:.4f}, Lon {c[1]:.4f}")


%%%%%%%%%%%%%%%%%%%%%%%%

resultados 

Cluster 0 (36.68, −88.24) → Valle del Mississippi / Tennessee–Kentucky

Cluster 1 (37.63, −77.72) → Costa Este (Virginia / Mid-Atlantic)

Cluster 2 (23.86, −157.86) → Hawái (outlier geográfico, normal)

Cluster 3 (39.19, −115.01) → Nevada / Oeste desértico

Cluster 4 (38.69, −98.10) → Tornado Alley (Kansas, Oklahoma)

%%%%%%%%%%%%%%%%%%%%%

guardamos resultados  de ML en parquet 

from pyspark.ml.feature import VectorAssembler

assembler = VectorAssembler(
    inputCols=["LATITUDE", "LONGITUDE"],
    outputCol="features"
)

df_vec = assembler.transform(df)

df_clustered = model.transform(df_vec)

df_clustered.write \
    .mode("overwrite") \
    .parquet("/home/dulce/Documentos/tornados_clusters_parquet")

tendencia temporal por año 

from pyspark.sql.functions import substring, col

df_time = df_clustered.withColumn(
    "YEAR",
    substring(col("YEARMONTH").cast("string"), 1, 4).cast("int")
)

events_per_year = (
    df_time.groupBy("YEAR")
           .count()
           .orderBy("YEAR")
)

events_per_year.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("/home/dulce/Documentos/tendencia_por_anio")

hotspots geograficos osea el cluster + mapa 

hotspots = (
    df_clustered.groupBy("cluster")
                .count()
                .orderBy("count", ascending=False)
)

hotspots.show()

sample = (
    df_clustered
        .select("LATITUDE", "LONGITUDE", "cluster")
        .sample(fraction=0.02, seed=42)
        .toPandas()
)


resultados visuales 

***********************************

pdf = (
    df_clustered
    .select("LATITUDE", "LONGITUDE", "cluster")
    .sample(fraction=0.02, seed=42)
    .toPandas()
)


creamos el mapa 

for _, row in pdf.iterrows():
    folium.CircleMarker(
        location=[row['LATITUDE'], row['LONGITUDE']],
        radius=3,
        color=colors[int(row['cluster'])],  # 👈 FIX AQUÍ
        fill=True,
        fill_opacity=0.6
    ).add_to(m)

m.save("mapa_clusters_tornados.html")

tendencias por año 

from pyspark.sql.functions import col, substring

df_year = df_raw.withColumn(
    "YEAR",
    substring(col("YEARMONTH").cast("string"), 1, 4).cast("int")
)

df_year.select("YEARMONTH", "YEAR").show(5)

df_trend = (
    df_year
    .groupBy("YEAR")
    .count()
    .orderBy("YEAR")
)

df_trend.show()

pdf_trend = df_trend.toPandas()

import matplotlib.pyplot as plt

plt.figure(figsize=(10,5))
plt.plot(pdf_trend['YEAR'], pdf_trend['count'], marker='o')
plt.xlabel("Año")
plt.ylabel("Número de tornados")
plt.title("Tendencia temporal de tornados por año")
plt.grid(True)
plt.show()

La tendencia temporal muestra una variación interanual en el número de tornados registrados. Se observan años con mayor actividad, lo que puede estar relacionado con patrones climáticos regionales y mejoras en los sistemas de reporte.

vamos a reconstruir el dataframe por cluster 

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans
from pyspark.sql.functions import col, substring

df_base = df_raw.select(
    "LATITUDE",
    "LONGITUDE",
    "YEARMONTH"
).dropna(subset=["LATITUDE", "LONGITUDE", "YEARMONTH"])

assembler = VectorAssembler(
    inputCols=["LATITUDE", "LONGITUDE"],
    outputCol="features"
)

df_vec = assembler.transform(df_base)

kmeans = KMeans(
    k=5,
    seed=42,
    featuresCol="features",
    predictionCol="cluster"
)

model = kmeans.fit(df_vec)

df_with_clusters = model.transform(df_vec)

df_with_clusters.select("LATITUDE", "LONGITUDE", "YEARMONTH", "cluster").show(5)

df_cluster_year = (
    df_with_clusters
    .withColumn(
        "YEAR",
        substring(col("YEARMONTH").cast("string"), 1, 4).cast("int")
    )
    .groupBy("YEAR", "cluster")
    .count()
    .orderBy("YEAR", "cluster")
)

df_cluster_year.show()

pdf_cluster_year = df_cluster_year.toPandas()

import matplotlib.pyplot as plt

plt.figure(figsize=(12,6))

for c in sorted(pdf_cluster_year['cluster'].unique()):
    data = pdf_cluster_year[pdf_cluster_year['cluster'] == c]
    plt.plot(data['YEAR'], data['count'], marker='o', label=f'Cluster {c}')

plt.xlabel("Año")
plt.ylabel("Número de eventos")
plt.title("Tendencia temporal de tornados por cluster")
plt.legend()
plt.grid(True)
plt.show()


animacion :D

from pyspark.sql.functions import substring, col

df_anim = (
    df_with_clusters
    .withColumn(
        "YEAR",
        substring(col("YEARMONTH").cast("string"), 1, 4).cast("int")
    )
    .select("LATITUDE", "LONGITUDE", "YEAR", "cluster")
)

reducimos tamaño 
df_anim_sample = df_anim.sample(fraction=0.02, seed=42)

convertimos a pandas 

pdf_anim = df_anim_sample.toPandas()

convertimos a formato GEoJSON 

import folium
from folium.plugins import TimestampedGeoJson

creamos lista de features

features = []

for _, row in pdf_anim.iterrows():
    features.append({
        "type": "Feature",
        "geometry": {
            "type": "Point",
            "coordinates": [row["LONGITUDE"], row["LATITUDE"]],
        },
        "properties": {
            "time": f"{int(row['YEAR'])}-01-01",
            "style": {"color": "red"},
            "icon": "circle",
            "iconstyle": {
                "fillColor": "red",
                "fillOpacity": 0.6,
                "stroke": "false",
                "radius": 4
            },
        },
    })

creamos el mapa base 

m = folium.Map(location=[37, -95], zoom_start=4)


creamos animacion temporal 

TimestampedGeoJson(
    {
        "type": "FeatureCollection",
        "features": features,
    },
    period="P1Y",
    add_last_point=False,
    auto_play=False,
    loop=False,
    max_speed=5,
    loop_button=True,
    date_options="YYYY",
    time_slider_drag_update=True,
).add_to(m)

guardamos 

m.save("/home/dulce/Documentos/animacion_tornados_temporal.html")


por cluster 

from pyspark.sql.functions import substring, col

df_anim = (
    df_with_clusters
    .withColumn(
        "YEAR",
        substring(col("YEARMONTH").cast("string"), 1, 4).cast("int")
    )
    .select("LATITUDE", "LONGITUDE", "YEAR", "cluster")
    .dropna()
)

df_anim_sample = df_anim.sample(fraction=0.02, seed=42)


pdf_anim = df_anim_sample.toPandas()


cluster_colors = {
    0: "red",
    1: "blue",
    2: "green",
    3: "purple",
    4: "orange"
}

import folium
from folium.plugins import TimestampedGeoJson

features = []

for _, row in pdf_anim.iterrows():
    features.append({
        "type": "Feature",
        "geometry": {
            "type": "Point",
            "coordinates": [row["LONGITUDE"], row["LATITUDE"]],
        },
        "properties": {
            "time": f"{int(row['YEAR'])}-01-01",
            "style": {"color": cluster_colors[int(row["cluster"])]},
            "icon": "circle",
            "iconstyle": {
                "fillColor": cluster_colors[int(row["cluster"])],
                "fillOpacity": 0.6,
                "stroke": "false",
                "radius": 4
            },
        },
    })

m = folium.Map(location=[37, -95], zoom_start=4)

TimestampedGeoJson(
    {
        "type": "FeatureCollection",
        "features": features,
    },
    period="P1Y",
    add_last_point=False,
    auto_play=False,
    loop=False,
    max_speed=4,
    loop_button=True,
    date_options="YYYY",
    time_slider_drag_update=True,
).add_to(m)

m.save("/home/dulce/Documentos/animacion_tornados_por_cluster.html")

---
