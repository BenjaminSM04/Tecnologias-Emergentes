# Analisis Exploratorio de Datos (EDA)

## 1. Estructura del dataset crudo

- Registros: **7787**
- Variables: **12**
- Duplicados por `show_id`: **0**

| Variable | Tipo | Nulos | % Nulos | Valores unicos |
|---|---|---|---|---|
| show_id | str | 0 | 0.00% | 7787 |
| type | str | 0 | 0.00% | 2 |
| title | str | 0 | 0.00% | 7787 |
| director | str | 2389 | 30.68% | 4049 |
| cast | str | 718 | 9.22% | 6831 |
| country | str | 507 | 6.51% | 681 |
| date_added | str | 10 | 0.13% | 1565 |
| release_year | int64 | 0 | 0.00% | 73 |
| rating | str | 7 | 0.09% | 14 |
| duration | str | 0 | 0.00% | 216 |
| listed_in | str | 0 | 0.00% | 492 |
| description | str | 0 | 0.00% | 7769 |

## 2. Estadisticos descriptivos (dataset procesado)

|       |   release_year |   year_added |   duration_value |   content_age_years |   description_len |   n_genres |   n_cast |
|:------|---------------:|-------------:|-----------------:|--------------------:|------------------:|-----------:|---------:|
| count |        7786    |      7776    |          7786    |             7776    |           7786    |    7786    |  7786    |
| mean  |        2013.93 |      2018.49 |            69.12 |                4.56 |            143.1  |       2.19 |     7.19 |
| std   |           8.76 |         1.39 |            50.95 |                8.73 |             10.61 |       0.79 |     4.86 |
| min   |        1925    |      2008    |             1    |               -3    |             61    |       1    |     0    |
| 25%   |        2013    |      2018    |             2    |                0    |            140    |       2    |     4    |
| 50%   |        2017    |      2019    |            88    |                1    |            146    |       2    |     8    |
| 75%   |        2018    |      2020    |           106    |                5    |            149    |       3    |    10    |
| max   |        2021    |      2021    |           312    |               93    |            248    |       3    |    50    |

## 3. Hallazgos principales

- El catalogo tiene 69.0% peliculas y 31.0% series.
- `director` es la variable con mas nulos (30.7%), se imputo como 'Desconocido'.
- Genero mas frecuente: **International Movies**; pais con mas titulos: **United States**.
- Rating mas frecuente: **TV-MA**; la audiencia 'Adultos' representa 45.4% del catalogo (clases desbalanceadas).
- Duracion media de peliculas: 99.3 min.
- Edad media del contenido al ser agregado: 4.6 anios.

## 4. Graficos

### Valores nulos
![Valores nulos](01_nulos.png)

### Tipo de contenido
![Tipo de contenido](02_tipo.png)

### Evolucion temporal
![Evolucion temporal](03_por_anio.png)

### Generos
![Generos](04_generos.png)

### Paises
![Paises](05_paises.png)

### Rating / audiencia
![Rating / audiencia](06_rating.png)

### Duracion
![Duracion](07_duracion.png)

### Correlaciones
![Correlaciones](08_correlacion.png)
