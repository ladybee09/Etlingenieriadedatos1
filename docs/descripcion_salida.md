# Descripción de `salida.csv`

Archivo consolidado del conjunto de datos Ames Housing, generado por el *data flow* `dataflowSalida final` en Azure Data Factory.

## Características generales

| Atributo | Valor |
|---|---|
| Filas | `2,930` (una por propiedad) |
| Columnas | `81` |
| Llave | `PID` (único, sin nulos) |
| Delimitador | coma (`,`) |
| Encabezado | primera fila |
| Convención de nombres | `snake_case` (excepto `PID`, `MS_sub_class`, `MS_zoning`, `heating_QC` y `pool_QC`, que conservan mayúsculas) |
| Ubicación | Azure Blob Storage (contenedor `amesdata`) y carpeta `out/` del repositorio |

## Tratamiento de valores ausentes

- **Variables cualitativas ausentes:** se representan con el texto `NA`.
- **Variables numéricas ausentes:** se representan con `0`.
- **Consecuencia:** en las columnas numéricas, un `0` puede significar una medida cero real o un dato no informado. Para distinguirlo, consulta la columna cualitativa asociada (por ejemplo, `garage_type = NA` junto a `garage_area = 0` indica que la propiedad no tiene garaje).
- No hay celdas vacías en el archivo.

## Fuentes

| Fuente | Contenido |
|---|---|
| CSV | `AmesProperty.csv`: atributos de lote, ubicación y estilo |
| PostgreSQL | `amesdbtemp`, `saleproperty` y `floordetail` (agregada por `pid`) |
| MongoDB | `garage`, `pool`, `bsmt` y `misc` (extraídas como CSV) |
| Derivada | Calculada en el *data flow* |

## Diccionario de columnas

| # | Columna | Fuente | Tipo | Faltantes (`NA` / `0`) |
|--:|---|---|---|---|
| 1 | `PID` | CSV | Entero (llave) | Ninguno |
| 2 | `MS_sub_class` | PostgreSQL (`amesdbtemp`) | Código numérico (16 valores) | Ninguno |
| 3 | `MS_zoning` | PostgreSQL (`amesdbtemp`) | Código numérico (7 valores) | Ninguno |
| 4 | `lot_frontage` | CSV | Numérico | `0`: 490 |
| 5 | `lot_area` | CSV | Numérico | Ninguno |
| 6 | `street` | CSV | Texto | Ninguno |
| 7 | `alley` | CSV | Texto | `NA`: 2,732 |
| 8 | `lot_shape` | CSV | Texto | Ninguno |
| 9 | `land_contour` | CSV | Texto | Ninguno |
| 10 | `utilities` | CSV | Texto | Ninguno |
| 11 | `lot_config` | CSV | Texto | Ninguno |
| 12 | `land_slope` | CSV | Texto | Ninguno |
| 13 | `neighborhood` | CSV | Texto | Ninguno |
| 14 | `condition_1` | CSV | Texto | Ninguno |
| 15 | `condition_2` | CSV | Texto | Ninguno |
| 16 | `bldg_type` | CSV | Texto | Ninguno |
| 17 | `house_style` | CSV | Texto | Ninguno |
| 18 | `overall_qual` | CSV | Entero (1–10) | Ninguno |
| 19 | `overall_cond` | CSV | Entero (1–9) | Ninguno |
| 20 | `year_built` | CSV | Año | Ninguno |
| 21 | `year_remod_add` | Derivada (CSV) | Año | Ninguno. Si `Year Remod/Add` es nulo, toma `Year Built` |
| 22 | `roof_style` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 23 | `roof_matl` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 24 | `exterior_1st` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 25 | `exterior_2nd` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 26 | `mas_vnr_type` | PostgreSQL (`amesdbtemp`) | Texto | `NA`: 23 (además existe la categoría `None`) |
| 27 | `mas_vnr_area` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 1,771 |
| 28 | `exter_qual` | PostgreSQL (`amesdbtemp`) | Código de calidad (1–5) | Ninguno |
| 29 | `exter_cond` | PostgreSQL (`amesdbtemp`) | Código de calidad (1–5) | Ninguno |
| 30 | `foundation` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 31 | `bsmt_qual` | MongoDB (`bsmt`) | Texto | `NA`: 80 |
| 32 | `bsmt_cond` | MongoDB (`bsmt`) | Texto | `NA`: 80 |
| 33 | `bsmt_exposure` | MongoDB (`bsmt`) | Texto | `NA`: 83 |
| 34 | `bsmt_fin_type_1` | MongoDB (`bsmt`) | Texto | `NA`: 80 |
| 35 | `bsmt_fin_sf_1` | MongoDB (`bsmt`) | Numérico | `0`: 931 |
| 36 | `bsmt_fin_type_2` | MongoDB (`bsmt`) | Texto | `NA`: 81 |
| 37 | `bsmt_fin_sf_2` | MongoDB (`bsmt`) | Numérico | `0`: 2,579 |
| 38 | `bsmt_unf_sf` | MongoDB (`bsmt`) | Numérico | `0`: 245 |
| 39 | `total_bsmt_sf` | MongoDB (`bsmt`) | Numérico | `0`: 80 |
| 40 | `heating` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 41 | `heating_QC` | PostgreSQL (`amesdbtemp`) | Código de calidad (1–5) | Ninguno |
| 42 | `central_air` | PostgreSQL (`amesdbtemp`) | Booleano (`true` / `false`) | Ninguno |
| 43 | `electrical` | PostgreSQL (`amesdbtemp`) | Texto | `NA`: 1 |
| 44 | `1st_flr_sf` | PostgreSQL (`amesdbtemp`) | Numérico | Ninguno |
| 45 | `2nd_flr_sf` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 1,678 |
| 46 | `low_qual_fin_sf` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 2,890 |
| 47 | `gr_liv_area` | Derivada | Numérico | Ninguno. `1st_flr_sf + 2nd_flr_sf + low_qual_fin_sf` |
| 48 | `bsmt_full_bath` | MongoDB (`bsmt`) | Entero | `0`: 1,709 |
| 49 | `bsmt_half_bath` | MongoDB (`bsmt`) | Entero | `0`: 2,930 (ver notas) |
| 50 | `full_bath` | PostgreSQL (`floordetail`) | Entero (suma por `pid`) | `0`: 11 |
| 51 | `half_bath` | PostgreSQL (`floordetail`) | Entero (suma por `pid`) | `0`: 1,843 |
| 52 | `bedroom` | PostgreSQL (`floordetail`) | Entero (suma por `pid`) | `0`: 8 |
| 53 | `kitchen_abv_gr` | PostgreSQL (`amesdbtemp`) | Entero | `0`: 3 |
| 54 | `kitchen_qual` | PostgreSQL (`amesdbtemp`) | Código de calidad (1–5) | Ninguno |
| 55 | `tot_rms_abv_grd` | PostgreSQL (`amesdbtemp`) | Entero | Ninguno |
| 56 | `functional` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 57 | `fireplaces` | PostgreSQL (`amesdbtemp`) | Entero | `0`: 1,422 |
| 58 | `fireplace_qu` | PostgreSQL (`amesdbtemp`) | Texto | `NA`: 1,422 |
| 59 | `garage_type` | MongoDB (`garage`) | Texto | `NA`: 157 |
| 60 | `garage_yr_blt` | MongoDB (`garage`) | Año | `0`: 159 |
| 61 | `garage_finish` | MongoDB (`garage`) | Texto | `NA`: 159 |
| 62 | `garage_cars` | MongoDB (`garage`) | Entero | `0`: 158 |
| 63 | `garage_area` | MongoDB (`garage`) | Numérico | `0`: 158 |
| 64 | `garage_qual` | MongoDB (`garage`) | Texto | `NA`: 159 |
| 65 | `garage_cond` | MongoDB (`garage`) | Texto | `NA`: 159 |
| 66 | `paved_drive` | PostgreSQL (`amesdbtemp`) | Texto | Ninguno |
| 67 | `wood_deck_sf` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 1,526 |
| 68 | `open_porch_sf` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 1,300 |
| 69 | `enclosed_porch` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 2,471 |
| 70 | `3ssn_porch` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 2,893 |
| 71 | `screen_porch` | PostgreSQL (`amesdbtemp`) | Numérico | `0`: 2,674 |
| 72 | `pool_area` | MongoDB (`pool`) | Numérico | `0`: 2,917 |
| 73 | `pool_QC` | MongoDB (`pool`) | Texto | `NA`: 2,917 |
| 74 | `fence` | PostgreSQL (`amesdbtemp`) | Texto | `NA`: 2,358 |
| 75 | `misc_feature` | MongoDB (`misc`) | Texto | `NA`: 2,824 |
| 76 | `misc_val` | MongoDB (`misc`) | Numérico | `0`: 2,827 |
| 77 | `mo_sold` | Derivada (`Sale Date`) | Entero (1–12) | Ninguno |
| 78 | `yr_sold` | Derivada (`Sale Date`) | Año (2006–2010) | Ninguno |
| 79 | `sale_type` | PostgreSQL (`saleproperty`) | Texto | Ninguno |
| 80 | `sale_condition` | PostgreSQL (`saleproperty`) | Texto | Ninguno |
| 81 | `sale_price` | PostgreSQL (`saleproperty`) | Entero (variable objetivo) | Ninguno |

## Notas sobre los datos

- **Códigos sin decodificar:** `MS_sub_class`, `MS_zoning`, `exter_qual`, `exter_cond`, `heating_QC` y `kitchen_qual` se entregan como códigos numéricos tal como vienen de `amesdbtemp`. Las tablas de catálogo (`mssubclass`, `mszoning`, `typequality`) no se incorporaron al flujo.
- **`bsmt_half_bath`:** vale `0` en las 2,930 filas, es decir, es una columna constante.
- **`lot_frontage`:** tiene 490 ceros. Por la regla de faltantes numéricos, es probable que incluya datos no informados y no solo frentes de lote nulos.
- **`condition_1` y `condition_2`:** mezclan códigos cortos (`Norm`, `PosA`, `RRAn`) con descripciones largas (`Adjacent to feeder street`) en la misma columna. Así llegan del CSV de origen y no se homologaron.
- **`garage_yr_blt`:** tiene 159 ceros, mientras que `garage_type` tiene 157 `NA`. Dos propiedades con tipo de garaje registrado tienen año de construcción en `0`.
- **`year_remod_add`:** en una fila es menor que `year_built`.
