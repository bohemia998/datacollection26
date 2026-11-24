# EDA summary

Generated: 2026-11-24T15:14:40+00:00

Dataset shape: **1192 rows x 51 columns**

## Descriptive statistics (numeric)

| column            |   count |     mean |      std |      min |     25% |     50% |      75% |       max |
|:------------------|--------:|---------:|---------:|---------:|--------:|--------:|---------:|----------:|
| date_start        |    1192 |  1746.21 |   235.89 | -1295    | 1623.75 | 1798    |  1915    |   1990    |
| color_h           |    1099 |    64.36 |    72.97 |     0    |   37    |   41    |    51    |    359    |
| color_s           |    1099 |    38.68 |    26.72 |     0    |   13    |   40    |    58    |     99    |
| color_l           |    1099 |    49.08 |    11.19 |     7    |   42    |   48    |    54    |     94    |
| colorfulness      |    1192 |    25.21 |    19.87 |     0    |    6.46 |   24.09 |    37.79 |    124.8  |
| height_cm         |    1137 |    90.77 |    59.53 |     6    |   47    |   76    |   121    |    448    |
| width_cm          |    1139 |   101.57 |   127.12 |     2    |   43.5  |   69    |   111.5  |   1945    |
| area_cm2          |    1137 | 11817.7  | 18406.4  |    54    | 2365    | 5336    | 12610    | 185136    |
| aspect_ratio      |    1137 |     1.23 |     1    |     0.02 |    0.76 |    1.16 |     1.41 |     20.29 |
| artwork_age_years |    1192 |   279.79 |   235.89 |    36    |  111    |  228    |   402.25 |   3321    |

## Categorical columns

- **era**: 6 unique values; top = 1500-1699 (200); top-5 = {'1500-1699': 200, '1700-1799': 200, '1800-1899': 200, 'Before 1500': 199, '1946-present': 199}
- **department_title**: 6 unique values; top = Painting and Sculpture of Europe (492); top-5 = {'Painting and Sculpture of Europe': 492, 'Arts of Asia': 296, 'Contemporary Art': 162, 'Arts of the Americas': 140, 'Modern Art': 100}
- **color_family**: 10 unique values; top = Orange (385); top-5 = {'Orange': 385, 'Neutral': 238, 'Yellow': 149, 'Red': 131, 'Unknown': 93}
- **color_temperature**: 4 unique values; top = Warm (756); top-5 = {'Warm': 756, 'Neutral': 238, 'Cool': 105, 'Unknown': 93}
- **orientation**: 4 unique values; top = Portrait (611); top-5 = {'Portrait': 611, 'Landscape': 472, 'Unknown': 55, 'Square': 54}
- **size_category**: 5 unique values; top = Medium (0.25-1 m2) (484); top-5 = {'Medium (0.25-1 m2)': 484, 'Small (<0.25 m2)': 302, 'Large (1-4 m2)': 269, 'Monumental (>4 m2)': 82, 'Unknown': 55}
- **medium_category**: 7 unique values; top = Oil (776); top-5 = {'Oil': 776, 'Ink': 219, 'Watercolor': 63, 'Tempera': 59, 'Other': 38}
- **artist_nationality**: 38 unique values; top = Unknown (629); top-5 = {'Unknown': 629, 'French': 157, 'American': 110, 'Italian': 91, 'Dutch': 34}
- **place_of_origin**: 80 unique values; top = United States (238); top-5 = {'United States': 238, 'France': 215, 'Italy': 126, 'Japan': 125, 'China': 94}

## Grouped analysis by era

| era          |   paintings |   with_color_data | top_color   |   top_color_share |   warm_share |   median_saturation |   median_lightness |   median_colorfulness |   median_area_m2 |
|:-------------|------------:|------------------:|:------------|------------------:|-------------:|--------------------:|-------------------:|----------------------:|-----------------:|
| Before 1500  |         199 |               188 | Orange      |              47.9 |         79.3 |                50   |                 49 |                 37.06 |            0.373 |
| 1500-1699    |         200 |               188 | Orange      |              36.7 |         73.4 |                35.5 |                 49 |                 22.16 |            0.477 |
| 1700-1799    |         200 |               181 | Orange      |              35.9 |         65.2 |                34   |                 49 |                 23.2  |            0.452 |
| 1800-1899    |         200 |               187 | Orange      |              38.5 |         69.5 |                37   |                 47 |                 22.16 |            0.394 |
| 1900-1945    |         194 |               175 | Orange      |              29.1 |         63.4 |                39   |                 48 |                 23.83 |            0.632 |
| 1946-present |         199 |               180 | Neutral     |              25.6 |         61.1 |                48   |                 48 |                 24.09 |            2     |

## Key findings

1. The cleaned dataset contains 1192 paintings from 6 departments, created between -1295 and 1990.
2. The most common dominant colour family overall is Orange (385 paintings); 93 paintings have no colour data.
3. Warm dominant colours make up 79.3% of paintings in 'Before 1500' and 61.1% in '1946-present'.
4. Median saturation changes from 50.0 ('Before 1500') to 48.0 ('1946-present'); median lightness from 49.0 to 48.0.
5. Median colourfulness: 37.06 in 'Before 1500' vs 24.09 in '1946-present'.
6. Median painting area grows from 0.373 m2 ('Before 1500') to 2.0 m2 ('1946-present').
7. Spearman correlation year vs saturation = -0.02, year vs lightness = -0.06, year vs log10(area) = 0.33.
8. 67.1% of the paintings are in the public domain; 25.8% are currently on view in the museum.

## Figures

- ![](../figures/fig1_paintings_per_era.png)
- ![](../figures/fig2_color_family_by_era.png)
- ![](../figures/fig3_color_timeline.png)
- ![](../figures/fig4_saturation_lightness_by_era.png)
- ![](../figures/fig5_colorfulness_by_department.png)
- ![](../figures/fig6_size_by_era.png)
- ![](../figures/fig7_correlation_heatmap.png)