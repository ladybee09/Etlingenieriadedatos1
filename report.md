## 1. Identificación del proyecto

* **Curso y unidad:** Maestría en Ciencia de Datos — Ingeniería de Datos I 
* **Nombre del proyecto:** Integración de Fuentes del Conjunto de Datos Ames Housing mediante Azure Data Factory
* **Integrantes del equipo:**
  * Lady Milena Rosales Jurado
  * Juan Pablo Vasquez Acosta
* **Fecha de entrega:** 28 de noviembre de 2026
* **Repositorio del proyecto:** `https://github.com/ladybee09/Etlingenieriadatos1`

---

## 2. Introducción y objetivo

### Introducción
El conjunto de datos inmobiliario de Ames, Iowa, se encuentra fragmentado en tres fuentes de distinta naturaleza tecnológica: un archivo plano (`AmesProperty.csv`) con los atributos base de las viviendas, una base de datos relacional en PostgreSQL (Neon) que almacena catálogos y detalles estructurales con múltiples registros por inmueble, y una base de datos documental en MongoDB Atlas que contiene colecciones independientes para garaje, piscina, sótano y características adicionales. Para consolidar esta información dispersa y resolver sus diferencias de esquema y cardinalidad, se utiliza **Azure Data Factory (ADF)** como herramienta de orquestación y transformación. El producto final esperado es el archivo unificado `salida.csv`, estructurado con una única fila por propiedad y los 81 campos requeridos listos para procesos analíticos.

### Objetivo
Construir y validar un flujo de extracción, transformación y carga (ETL) en **Azure Data Factory** que integre, consolide y transforme los registros provenientes del archivo `AmesProperty.csv`, las tablas relacionales en **PostgreSQL (Neon)** y las colecciones documentales en **MongoDB Atlas** mediante la llave de identificación `PID`, garantizando la conservación de una única fila por propiedad y la generación verificada de los **81 campos** exigidos en el archivo de salida `salida.csv.

## 3. Fuentes de datos y exploración

Se presenta el inventario de fuentes.

### 3.1 Exploración de `AmesProperty.csv`

Se inspeccionó el archivo `sources/AmesProperty.csv` mediante un script en Python (`pandas`), obteniendo las siguientes características observadas:

* **Estructura y formato:** Cuenta con **2,930 filas** (sin contar el encabezado) y **19 columnas**, delimitadas por punto y coma (`;`), con codificación **UTF-8** y terminación de línea `CRLF`.
* **Comportamiento de `PID`:** La columna `PID` tiene tipo de dato `int64`, presenta **2,930 valores únicos** (sin registros duplicados) y **0 valores nulos**, lo que indica una correspondencia directa de un registro por propiedad en esta fuente.
* **Columnas incluidas (19):** `PID`, `Lot Frontage`, `Lot Area`, `Street`, `Alley`, `Lot Shape`, `Land Contour`, `Utilities`, `Lot Config`, `Land Slope`, `Neighborhood`, `Condition 1`, `Condition 2`, `Bldg Type`, `House Style`, `Overall Qual`, `Overall Cond`, `Year Built` y `Year Remod/Add`.

### 3.2 PostgreSQL en Neon

La base de datos relacional alojada en PostgreSQL (Neon) centraliza las características estructurales principales de cada inmueble, los datos de transacción comercial, el desglose interno por pisos y los catálogos maestros de clasificación y calidad.

#### Inventario y caracterización de objetos utilizados

| Objeto (`public`) | Propósito en el modelo | Campos relevantes | Llave declarada / candidata | Cardinalidad respecto a `PID` | Filas observadas | Hallazgos de calidad (faltantes, duplicados y correspondencia) | Campos que aporta a `salida.csv` |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- | :--- |
| **`amesdbtemp`** | Tabla principal de propiedades con atributos físicos, recubrimientos, instalaciones, porches y llaves de catálogo. | `pid`, `"MS SubClass"`, `"MS Zoning"`, `"Exter Qual"`, `"Exter Cond"`, `"Heating QC"`, `"Kitchen Qual"`, `"Roof Style"`, `"Exterior 1st"`, `"1st Flr SF"`, `"2nd Flr SF"`, `"TotRms AbvGrd"`, `"Central Air"`, `fireplaces`. | `PK`: `pid` (`bigint`) | **1 : 1** | **2,930** | **0 duplicados** (`2,930` `pid` únicos). **0 códigos sin correspondencia** contra `mssubclass` y `mszoning`. Nulos únicamente en atributos opcionales de acabados o elementos no presentes en todas las viviendas. | `pid` (llave maestra), características estructurales, exteriores, porches e indicadores de calidad/zonificación decodificados. |
| **`saleproperty`** | Almacena la información transaccional y comercial de la venta de cada inmueble. | `pid`, `"Sale Date"`, `"Sale Type"`, `"Sale Condition"`, `saleprice`. | `PK` / `FK`: `pid` (`bigint` -> `amesdbtemp.pid`) | **1 : 1** | **2,930** | **0 duplicados** (`2,930` `pid` únicos). Correspondencia íntegra 1 a 1 con `amesdbtemp`. | `Sale Date` (o año/mes de venta), `Sale Type`, `Sale Condition` y `saleprice` (variable objetivo). |
| **`floordetail`** | Registra la distribución interna de habitaciones y baños desagregada por nivel/piso de la vivienda. | `pid`, `"Floor"`, `bedrooms`, `"Full Bath"`, `"Half Bath"`. | `PK` compuesta: `(pid, "Floor")`; `FK`: `pid` -> `amesdbtemp.pid` | **1 : N** | **4,182** | **0 duplicados** sobre `(pid, "Floor")` (`4,182` combinaciones únicas). Los `4,182` registros corresponden a **2,930 `pid` únicos** (múltiples pisos por propiedad). | Totales consolidados por propiedad: habitaciones (`bedrooms`), baños completos (`Full Bath`) y medios baños (`Half Bath`). |
| **`mssubclass`** | Catálogo maestro que describe el tipo de edificación y estilo constructivo según su código numérico. | `code` (`bigint`), `description` (`varchar(53)`). | `PK`: `code` | **N : 1** (catálogo referenciado desde `amesdbtemp."MS SubClass"`) | **16** | **0 duplicados** en `code`; **0 registros** en `amesdbtemp` sin correspondencia (`sin_mssubclass = 0`). | Descripción estandarizada de la subclase de vivienda (`MS SubClass`). |
| **`mszoning`** | Catálogo de clasificación de zonificación urbana o rural del terreno. | `id` (`bigint`), `code` (`varchar(7)`), `description` (`varchar(29)`). | `PK`: `id` (`code` candidata) | **N : 1** (catálogo referenciado desde `amesdbtemp."MS Zoning"`) | **8** | **0 duplicados** en `id`; **0 registros** en `amesdbtemp` sin correspondencia (`sin_mszoning = 0`). | Código y/o descripción de zonificación (`MS Zoning`). |
| **`typequality`** | Catálogo estandarizado de niveles de calidad y condición física de materiales y acabados. | `id` (`bigint`), `code` (`varchar(2)`), `description` (`varchar(15)`). | `PK`: `id` (`code` candidata) | **N : 1** (catálogo referenciado por `Exter Qual`, `Exter Cond`, `Heating QC`, `Kitchen Qual`) | **5** | **0 duplicados** en `id`; dominio cerrado y tipado de 5 niveles de calificación. | Etiquetas homologadas de calidad/condición exterior, calefacción y cocina. |

#### Tratamiento especial de `FloorDetail` (cardinalidad `1:N`)

A diferencia de `amesdbtemp` y `saleproperty` (que mantienen granularidad de una fila por `PID`), **`floordetail` presenta una relación `1:N` respecto a `PID`**, acumulando **4,182 filas para las 2,930 propiedades** (`1,252` registros adicionales correspondientes a segundos pisos o niveles adicionales). Su llave primaria declarada es compuesta: `(pid, "Floor")`.

Si se realizara un cruce (`JOIN`) directo entre `amesdbtemp` y `floordetail` sin agregación previa, las propiedades de más de un piso se duplicarían en `salida.csv` (alterando el grano de 1 fila = 1 propiedad y distorsionando el precio de venta). Por ello, en el flujo de integración de Azure Data Factory se consolida `floordetail` agrupando por `pid` (sumando `bedrooms`, `Full Bath` y `Half Bath` por inmueble) antes de unirlo con el resto de fuentes.

---

#### Evidencia mínima ejecutada en PostgreSQL (Neon vía `NeonConn`)

##### 1. Estructura y esquema (`sources/scriptAmesDB.sql`)

```sql
CREATE TABLE mssubclass (
    description character varying(53),
    code bigint NOT NULL,
    CONSTRAINT pk_mssubclass PRIMARY KEY (code)
);

CREATE TABLE mszoning (
    id bigint NOT NULL,
    description character varying(29),
    code character varying(7),
    CONSTRAINT pk_mszoning PRIMARY KEY (id)
);

CREATE TABLE typequality (
    id bigint NOT NULL,
    code character varying(2),
    description character varying(15),
    CONSTRAINT pk_quality PRIMARY KEY (id)
);

CREATE TABLE amesdbtemp (
    "Exter Cond" bigint,
    "Exter Qual" bigint,
    "Heating QC" bigint,
    "Kitchen Qual" bigint,
    "MS Zoning" bigint,
    pid bigint,
    "Roof Style" character varying(7),
    "Roof Matl" character varying(7),
    "Exterior 1st" character varying(7),
    "Exterior 2nd" character varying(7),
    "Mas Vnr Type" character varying(7),
    "Mas Vnr Area" bigint,
    foundation character varying(6),
    heating character varying(5),
    "Central Air" boolean,
    electrical character varying(5),
    "1st Flr SF" bigint,
    "2nd Flr SF" bigint,
    "Low Qual Fin SF" bigint,
    "Kitchen AbvGr" bigint,
    "TotRms AbvGrd" bigint,
    functional character varying(4),
    fireplaces bigint,
    "Fireplace Qu" character varying(2),
    "Paved Drive" character varying(1),
    "Wood Deck SF" bigint,
    "Open Porch SF" bigint,
    "Enclosed Porch" bigint,
    "3Ssn Porch" bigint,
    "Screen Porch" bigint,
    fence character varying(5),
    "MS SubClass" bigint,
    CONSTRAINT pk_amesdb PRIMARY KEY (pid)
);

CREATE TABLE saleproperty (
    pid bigint NOT NULL,
    "Sale Date" timestamp without time zone,
    "Sale Type" character varying(5),
    "Sale Condition" character varying(7),
    saleprice bigint,
    CONSTRAINT pk_saleproperty PRIMARY KEY (pid),
    CONSTRAINT fk_saleproperty_amesdbtemp FOREIGN KEY (pid) REFERENCES public.amesdbtemp (pid)
);

CREATE TABLE floordetail (
    pid bigint NOT NULL,
    "Floor" bigint NOT NULL,
    bedrooms bigint,
    "Full Bath" bigint,
    "Half Bath" bigint,
    CONSTRAINT pk_floordetail PRIMARY KEY (pid, "Floor"),
    CONSTRAINT fk_floordetail_amesdbtemp FOREIGN KEY (pid) REFERENCES public.amesdbtemp (pid)
);
```

##### 2. Consulta de conteo de filas por tabla

```sql
SELECT 'amesdbtemp' AS tabla, COUNT(*) AS filas FROM public.amesdbtemp
UNION ALL SELECT 'saleproperty', COUNT(*) FROM public.saleproperty
UNION ALL SELECT 'floordetail', COUNT(*) FROM public.floordetail
UNION ALL SELECT 'mssubclass', COUNT(*) FROM public.mssubclass
UNION ALL SELECT 'mszoning', COUNT(*) FROM public.mszoning
UNION ALL SELECT 'typequality', COUNT(*) FROM public.typequality;
```

**Resultado observado:**

| `tabla` | `filas` |
| :--- | :---: |
| `amesdbtemp` | **2,930** |
| `saleproperty` | **2,930** |
| `floordetail` | **4,182** |
| `mssubclass` | **16** |
| `mszoning` | **8** |
| `typequality` | **5** |

##### 3. Comprobación de duplicados según llave e integridad referencial

```sql
SELECT 'amesdbtemp (pid)' AS objeto, COUNT(*) AS total_filas, COUNT(DISTINCT pid) AS unicos FROM public.amesdbtemp
UNION ALL
SELECT 'saleproperty (pid)', COUNT(*), COUNT(DISTINCT pid) FROM public.saleproperty
UNION ALL
SELECT 'floordetail (pid, Floor)', COUNT(*), COUNT(DISTINCT (pid, "Floor")) FROM public.floordetail
UNION ALL
SELECT 'floordetail (solo pid)', COUNT(*), COUNT(DISTINCT pid) FROM public.floordetail
UNION ALL
SELECT 'sin_mssubclass', COUNT(*), 0 FROM public.amesdbtemp a LEFT JOIN public.mssubclass c ON a."MS SubClass" = c.code WHERE a."MS SubClass" IS NOT NULL AND c.code IS NULL
UNION ALL
SELECT 'sin_mszoning', COUNT(*), 0 FROM public.amesdbtemp a LEFT JOIN public.mszoning z ON a."MS Zoning" = z.id WHERE a."MS Zoning" IS NOT NULL AND z.id IS NULL;
```

**Resultado observado:**

| `objeto` | `total_filas` | `unicos` | Interpretación |
| :--- | :---: | :---: | :--- |
| `amesdbtemp (pid)` | 2,930 | 2,930 | Sin duplicados en llave primaria. |
| `saleproperty (pid)` | 2,930 | 2,930 | Sin duplicados en llave primaria (`1:1`). |
| `floordetail (pid, Floor)` | 4,182 | 4,182 | Sin duplicados en llave primaria compuesta. |
| `floordetail (solo pid)` | 4,182 | 2,930 | Confirma relación `1:N` (`2,930` inmuebles distintos). |
| `sin_mssubclass` | 0 | 0 | Integridad referencial completa. |
| `sin_mszoning` | 0 | 0 | Integridad referencial completa. |

##### 4. Ejemplo de la relación entre `PID` y el detalle por piso (`FloorDetail`)

```sql
SELECT f.pid, f."Floor", f.bedrooms, f."Full Bath", f."Half Bath", s.saleprice
FROM public.floordetail f
LEFT JOIN public.saleproperty s ON s.pid = f.pid
WHERE f.pid IN (
    SELECT pid
    FROM public.floordetail
    GROUP BY pid
    HAVING COUNT(*) > 1
    ORDER BY pid
    LIMIT 3
)
ORDER BY f.pid, f."Floor";
```

**Resultado observado:**

| `pid` | `Floor` | `bedrooms` | `Full Bath` | `Half Bath` | `saleprice` |
| :---: | :---: | :---: | :---: | :---: | :---: |
| `526354070` | 1 | 0 | 0 | 1 | 206,900 |
| `526354070` | 2 | 4 | 2 | 0 | 206,900 |
| `526355080` | 1 | 1 | 1 | 1 | 345,000 |
| `526355080` | 2 | 3 | 1 | 0 | 345,000 |
| `527105010` | 1 | 1 | 0 | 1 | 189,900 |
| `527105010` | 2 | 2 | 2 | 0 | 189,900 |

Como se observa en la muestra, cada inmueble tiene registros separados por nivel (`Floor = 1` y `Floor = 2`), mientras que `saleprice` pertenece al nivel de propiedad (`PID`). Por ejemplo, el inmueble `526354070` registra `0` habitaciones y `1` medio baño en el piso 1, más `4` habitaciones y `2` baños completos en el piso 2 (totalizando `4` habitaciones, `2` baños completos y `1` medio baño para la propiedad).


**Evidencia ejecutada en POstgreSQL (Neon vía NeonConn desde Azure)
![Conteo de filas por tabla en Neon](docs/Capturas_de_pantalla/Pantallazo_conteo_neon.png)
![Comprobación de duplicados e integridad referencial en Neon](docs/Capturas_de_pantalla/Pantallazo_duplicados_neon.png)
![Ejemplo de relación entre PID y floordetail en Neon](docs/Capturas_de_pantalla/Pantallazo_floordetail_neon.png)


### 3.3 MongoDB Atlas

#### `garage`
- **Campos y tipos observados:** `_id` (`ObjectId` / `$oid`), `PID` (`Int64` / `$numberLong`), `Order` (`$numberLong`), `Garage Type` (`string`), `Garage Yr Blt` (`$numberLong`), `Garage Finish` (`string`), `Garage Cars` (`$numberLong`), `Garage Area` (`$numberLong`), `Garage Qual` (`string`), `Garage Cond` (`string`).
- **Cantidad de documentos:** 2,773 documentos.
- **Presencia y tipo de `PID`:** Presente en 2,773/2,773 documentos (100%), tipo entero largo (`$numberLong`).
- **Duplicados o sin `PID`:** 0 `PID` duplicados y 0 documentos sin `PID`.
- **Campos opcionales o ausentes:** `Garage Area` (2,772/2,773), `Garage Cars` (2,772/2,773), `Garage Qual` (2,772/2,773), `Garage Cond` (2,772/2,773), `Garage Yr Blt` (2,772/2,773) y `Garage Finish` (2,771/2,773).
- **Documento ausente vs. campo ausente vs. nulo vs. cero válido:** Si una propiedad no tiene garaje o no quedó registrada en la colección, el documento está ausente (`2,773 / 2,930` propiedades = **94.64%** de cobertura); cuando el documento existe pero no trae cierto atributo, es un campo ausente; un valor nulo (`null`) indica falta de dato explícita; y un `0` válido (por ejemplo en área o puestos) representa medición cero confirmada.
- **Aporte a la salida:** Atributos estructurales y de capacidad/calidad del garaje asociados al inmueble (`PID`).

![Muestra de estructura de garage en MongoDB](docs/Capturas_de_pantalla/captura_garage.png)

#### `pool`
- **Campos y tipos observados:** `_id` (`$oid`), `PID` (`$numberLong`), `Pool Area` (`$numberLong`), `Pool QC` (`string`).
- **Cantidad de documentos:** 13 documentos.
- **Presencia y tipo de `PID`:** Presente en 13/13 documentos (100%), tipo entero largo (`$numberLong`).
- **Duplicados o sin `PID`:** 0 `PID` duplicados y 0 documentos sin `PID`.
- **Campos opcionales o ausentes:** Los 4 campos aparecen en los 13 documentos existentes; sin embargo, la colección en sí es opcional a nivel de propiedad (`13 / 2,930` = **0.44%** de cobertura).
- **Documento ausente vs. campo ausente vs. nulo vs. cero válido:** La ausencia de documento (`2,917` propiedades sin documento en `pool`) indica que la vivienda no cuenta con piscina registrada en esta colección; un campo ausente o `null` indicaría dato no informado, mientras que `0` en `Pool Area` representaría área nula numérica válida si existiera.
- **Aporte a la salida:** Área y calidad de piscina (`Pool Area`, `Pool QC`) vinculadas por `PID`.

![Muestra de estructura de pool en MongoDB](docs/Capturas_de_pantalla/captura_pool.png)

#### `bsmt`
- **Campos y tipos observados:** `_id` (`$oid`), `PID` (`$numberLong`), `Bsmt Qual` (`string`), `Bsmt Cond` (`string`), `Bsmt Exposure` (`string`), `BsmtFin Type 1` (`string`), `BsmtFin SF 1` (`$numberLong`), `BsmtFin Type 2` (`string`), `BsmtFin SF 2` (`$numberLong`), `Bsmt Unf SF` (`$numberLong`), `Total Bsmt SF` (`$numberLong`), `Bsmt Full Bath` (`$numberLong`), `Bsmt Half Bath` (`$numberLong`).
- **Cantidad de documentos:** 2,851 documentos.
- **Presencia y tipo de `PID`:** Presente en 2,851/2,851 documentos (100%), tipo entero largo (`$numberLong`).
- **Duplicados o sin `PID`:** 0 `PID` duplicados y 0 documentos sin `PID`.
- **Campos opcionales o ausentes:** `Bsmt Cond`, `Bsmt Full Bath`, `Bsmt Half Bath`, `Bsmt Qual`, `Bsmt Unf SF`, `BsmtFin SF 1`, `BsmtFin SF 2`, `BsmtFin Type 1` y `Total Bsmt SF` están en 2,850/2,851; `BsmtFin Type 2` en 2,849/2,851; `Bsmt Exposure` en 2,847/2,851.
- **Documento ausente vs. campo ausente vs. nulo vs. cero válido:** Documento ausente (`2,851 / 2,930` = **97.30%** de cobertura) implica propiedad sin documento de sótano; campo ausente o `null` implica atributo no presente/no informado; un `0` válido (como `BsmtFin SF 2 = 0` o baños en `0`) indica ausencia de ese subelemento o metraje cero medido.
- **Aporte a la salida:** Metrajes, acabados, exposición y baños del sótano asociados a `PID`.

![Muestra de estructura de bsmt en MongoDB](docs/Capturas_de_pantalla/captura_bsmt.png)

#### `misc`
- **Campos y tipos observados:** `_id` (`$oid`), `PID` (`$numberLong`), `Misc Feature` (`string`), `Misc Val` (`$numberLong`).
- **Cantidad de documentos:** 106 documentos.
- **Presencia y tipo de `PID`:** Presente en 106/106 documentos (100%), tipo entero largo (`$numberLong`).
- **Duplicados o sin `PID`:** 0 `PID` duplicados y 0 documentos sin `PID`.
- **Campos opcionales o ausentes:** `Misc Feature` y `Misc Val` están presentes en 106/106 documentos; a nivel de universo de propiedades es una colección escasa (`106 / 2,930` = **3.62%** de cobertura).
- **Documento ausente vs. campo ausente vs. nulo vs. cero válido:** Documento ausente indica que la propiedad no tiene características misceláneas adicionales registradas; un `0` en `Misc Val` indicaría valor monetario cero registrado, distinto de un campo ausente o `null`.
- **Aporte a la salida:** Característica miscelánea (`Misc Feature`) y su valor (`Misc Val`) por `PID`.

![Muestra de estructura de misc en MongoDB](docs/Capturas_de_pantalla/captura_misc.png)
