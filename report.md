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

### 3.4 Síntesis de la exploración

| Fuente y objeto | Llave | Cardinalidad respecto a PID | Tamaño observado | Problema de calidad | Aporte a la salida |
|---|---|---|---:|---|---|
| **CSV: `AmesProperty.csv`** | `PID` | `1:1` | 2,930 filas | Separador irregular / formato de archivo plano; atributos base que deben cruzarse con fuentes externas sin perder filas del universo | Universo maestro de propiedades (`PID`) y atributos generales de lote, ubicación y estilo |
| **PostgreSQL: `amesdbtemp`** | `pid` (PK) | `1:1` | 2,930 filas | Nulos en atributos opcionales de acabados; 0 duplicados y 0 códigos huérfanos frente a catálogos | Atributos físicos principales, recubrimientos, porches y llaves foráneas de catálogo |
| **PostgreSQL: `saleproperty`** | `pid` (PK/FK) | `1:1` | 2,930 filas | Ninguno (integridad referencial 100% con `amesdbtemp` y 0 duplicados) | `Sale Date`, `Sale Type`, `Sale Condition` y variable objetivo `saleprice` |
| **PostgreSQL: `floordetail`** | `(pid, "Floor")` (PK) / `pid` (FK) | `1:N` | 4,182 filas | Granularidad por piso (múltiples filas por `pid`) que duplicaría propiedades si se une directamente sin agregar | Totales consolidados por propiedad: `bedrooms`, `Full Bath` y `Half Bath` |
| **PostgreSQL: `mssubclass`** | `code` (PK) | `N:1` (catálogo) | 16 filas | Ninguno (0 duplicados y 0 registros sin correspondencia) | Descripción estandarizada de `MS SubClass` |
| **PostgreSQL: `mszoning`** | `id` (PK) | `N:1` (catálogo) | 8 filas | Ninguno (0 duplicados y 0 registros sin correspondencia) | Descripción estandarizada de `MS Zoning` |
| **PostgreSQL: `typequality`** | `id` / `code` | `N:1` (catálogo) | 5 filas | Ninguno (catálogo estandarizado de niveles de calidad/condición) | Escalas estandarizadas de calidad y condición física |
| **MongoDB: `garage`** | `PID` (`$numberLong`) | `1:0..1` | 2,773 docs | Cobertura parcial (`94.64%`, 157 propiedades sin documento) y campos ausentes puntuales (`Garage Finish`, `Garage Yr Blt`, etc.); nombre de llave en mayúscula (`PID`) | Características, capacidad (`Garage Cars`), área (`Garage Area`) y condición del garaje |
| **MongoDB: `pool`** | `PID` (`$numberLong`) | `1:0..1` | 13 docs | Muy baja cobertura (`0.44%`, 2,917 propiedades sin documento de piscina) | `Pool Area` y `Pool QC` |
| **MongoDB: `bsmt`** | `PID` (`$numberLong`) | `1:0..1` | 2,851 docs | Cobertura parcial (`97.30%`, 79 propiedades sin documento) y ausencia puntual de `Bsmt Exposure` y `BsmtFin Type 2` | Metrajes, acabados, exposición y baños del sótano |
| **MongoDB: `misc`** | `PID` (`$numberLong`) | `1:0..1` | 106 docs | Baja cobertura (`3.62%`, 2,824 propiedades sin documento) | `Misc Feature` y `Misc Val` |

#### Hallazgos que modificaron el diseño del ETL

- **Preservación del universo mediante `LEFT JOIN`:** Dado que las colecciones de MongoDB (`garage`, `pool`, `bsmt`, `misc`) tienen cobertura parcial respecto a las 2,930 propiedades (`0.44%` a `97.30%`), el diseño del flujo exige uniones externas por la izquierda (`LEFT JOIN`) tomando como eje los 2,930 `PID` base para evitar descartar viviendas que carecen de piscina, garaje, sótano o características misceláneas.
- **Agregación obligatoria de `floordetail` (`1:N`):** Al comprobar que `floordetail` contiene 4,182 registros desagregados por piso para 2,930 `pid` únicos, fue necesario agregar previamente por `pid` (`SUM` de habitaciones y baños) antes del cruce principal para mantener la granularidad `1:1` de `salida.csv`.
- **Homologación de tipos de llave:** Venian en formatos diferentes, como el amesproerty el cual se cambió antes de ejecutar los cruces.
- **Tratamiento diferenciado de ausencias y ceros:** Distinguir entre documento ausente en MongoDB (propiedad sin esa instalación), campo ausente/nulo y `0` válido permitió definir reglas explícitas de imputación o valores por defecto sin confundir ausencia estructural con falta de medición.

## 4. Diseño de la integración

El universo de propiedades se define sobre las **2,930 propiedades únicas** identificadas por `PID` (`pid` en PostgreSQL y `PID` en MongoDB Atlas), preservando la granularidad de **una fila por propiedad (`1:1`)** en la salida integrada.

### Preguntas clave del diseño de integración

- **¿Qué fuente determina la lista base de `PID`?** El conjunto base de 2,930 propiedades (`PID` únicos) viene dado por el núcleo de propiedades (`amesdbtemp` / `saleproperty` con 2,930 registros únicos y `AmesProperty.csv` con 2,930 filas), sobre el cual se anclan los atributos complementarios.
- **¿Qué cardinalidad se encontró antes de cada unión?** Se encontraron relaciones `1:1` entre `amesdbtemp` (2,930) y `saleproperty` (2,930); una relación `1:N` en `floordetail` (4,182 filas para 2,930 `pid` únicos); relaciones `N:1` hacia catálogos (`mssubclass` con 16, `mszoning` con 8 y `typequality` con 5); y relaciones opcionales `1:0..1` (sin duplicados por `PID`) en las colecciones de MongoDB: `garage` (2,773 docs), `bsmt` (2,851 docs), `misc` (106 docs) y `pool` (13 docs).
- **¿Qué objetos debieron agregarse antes de unirlos?** `floordetail` (4,182 registros por piso) se agrupó previamente por `pid` para consolidar métricas por vivienda (habitaciones, baños completos y medios baños) y evitar duplicar propiedades al unir.
- **¿Qué tipo de unión se utilizó con cada fuente y por qué?** Se utilizaron uniones por la izquierda (`LEFT JOIN`) sobre `PID` / `pid` (y cruces con catálogos sin pérdida de registros), porque las colecciones de MongoDB (`garage`, `bsmt`, `misc`, `pool`) tienen cobertura parcial frente a las 2,930 propiedades y un `INNER JOIN` habría descartado propiedades válidas sin garaje, sótano, piscina o elementos misceláneos.
- **¿Cómo se conservaron las propiedades sin registro en `pool`, `garage`, `bsmt` o `misc`?** Mediante `LEFT JOIN` desde el universo base de 2,930 `PID`, conservando todas las propiedades aunque no tengan documento en `garage` (157 sin documento), `bsmt` (79 sin documento), `misc` (2,824 sin documento) o `pool` (2,917 sin documento), tratando la ausencia de documento de forma distinta a un campo faltante o un cero válido.
- **¿Cómo se comprobó que ninguna unión multiplicara propiedades?** Se verificó que `amesdbtemp` y `saleproperty` tuvieran 0 duplicados en `pid`, que `floordetail` quedara agregado a 1 fila por `pid` antes del cruce, que cada colección de MongoDB tuviera 0 `PID` duplicados, y que el conteo total de filas tras cada unión se mantuviera en 2,930.
- **¿Cómo se comprobó que ninguna unión eliminara propiedades esperadas?** Se comparó el conjunto de `PID` únicos antes y después de cada paso (`2,930` `PID` únicos conservados) y se validó la correspondencia referencial (`0` `pid` huérfanos en tablas relacionales y cobertura exacta de `2,773`, `13`, `2,851` y `106` `PID` en MongoDB).

### Tabla de decisiones del flujo de integración

| Paso | Entrada izquierda | Entrada derecha | Preparación previa | Tipo de unión | Llave | Filas antes y después | Justificación |
|---|---|---|---|---|---|---|---|
| 1 | Universo base (`2,930` `PID`) | `saleproperty` (`2,930`) | Validación de llave única `pid` (`0` duplicados) | `LEFT JOIN` (`1:1`) | `PID` = `pid` | `2,930` -> `2,930` | Incorpora atributos de venta manteniendo correspondencia `1:1`[span_23](start_span)[span_23](end_span)[span_24](start_span)[span_24](end_span). |
| 2 | Resultado paso 1 (`2,930`) | `floordetail` (`4,182`) | Agregación por `pid` (totales de habitaciones y baños) | `LEFT JOIN` (`1:1` tras agregar) | `PID` = `pid` | `2,930` -> `2,930` | Evita multiplicar filas por piso (`1:N`) y aporta totales por inmueble[span_25](start_span)[span_25](end_span)[span_26](start_span)[span_26](end_span). |
| 3 | Resultado paso 2 (`2,930`) | Catálogos (`mssubclass`, `mszoning`, `typequality`) | Validación de códigos y llaves (`0` huérfanos) | `LEFT JOIN` (`N:1`) | Código / ID | `2,930` -> `2,930` | Añade descripciones estandarizadas sin perder filas[span_27](start_span)[span_27](end_span)[span_28](start_span)[span_28](end_span). |
| 4 | Resultado paso 3 (`2,930`) | `garage` (`2,773`), `bsmt` (`2,851`), `misc` (`106`), `pool` (`13`) | Normalización de `PID` (`$numberLong` a entero) y validación de `0` duplicados | `LEFT JOIN` (`1:0..1`) | `PID` | `2,930` -> `2,930` | Conserva propiedades sin esos elementos y evita descartar registros por cobertura parcial[span_29](start_span)[span_29](end_span)[span_30](start_span)[span_30](end_span). |

## 5. Transformaciones

### Regla 1: Consolidación de distribución interna por propiedad (`1:N` a `1:1`)
- **Origen:** Tabla `floordetail` (4,182 filas, llave compuesta `(pid, "Floor")`) en PostgreSQL (Neon).
- **Operación:** Agrupación por `pid` sumando habitaciones (`bedrooms`), baños completos (`Full Bath`) y medios baños (`Half Bath`) para obtener totales por propiedad.
- **Tratamiento de faltantes:** Si una propiedad no tiene registros en `floordetail` o presenta faltantes en los conteos de pisos/baños, se asigna `0` en la métrica consolidada sin eliminar la vivienda del universo.
- **Resultado esperado:** Una fila por `pid` con los totales consolidados de dormitorios y baños, manteniendo el universo de 2,930 propiedades.
- **Validación:** Verificación de `0` filas duplicadas por `pid` tras la agregación y conservación de las 2,930 propiedades únicas.

### Regla 2: Estandarización de catálogos maestros (`N:1`)
- **Origen:** Tablas `mssubclass` (16 filas), `mszoning` (8 filas) y `typequality` (5 filas) en PostgreSQL (Neon), referenciadas desde `amesdbtemp`.
- **Operación:** Cruce por código/identificador (`code` / `id`) para enriquecer las clasificaciones y escalas de calidad/condición con sus descripciones normalizadas.
- **Tratamiento de faltantes:** Los valores nulos o ausentes en atributos opcionales de acabados/calidad se conservan como nulos o categoría no informada sin descartar filas.
- **Resultado esperado:** Atributos descriptivos consistentes y estandarizados asociados a cada propiedad sin alterar el conteo de 2,930 filas.
- **Validación:** Comprobación de `0` registros sin correspondencia (`sin_mssubclass = 0`, `sin_mszoning = 0`) y `0` duplicados en las llaves de catálogo.

### Regla 3: Normalización de llave y tipos en colecciones de MongoDB (`garage`, `pool`, `bsmt`, `misc`)
- **Origen:** Colecciones `garage` (2,773 docs), `pool` (13 docs), `bsmt` (2,851 docs) y `misc` (106 docs) en MongoDB Atlas (`sources/mongoCollections`).
- **Operación:** Extracción y conversión de `PID` (desde `$numberLong` / entero largo) para homologarlo con `pid` del modelo base, y selección de atributos relevantes de garaje, piscina, sótano y elementos misceláneos.
- **Tratamiento de faltantes:** Se distingue entre documento ausente en la colección (propiedad sin ese elemento, conservada mediante `LEFT JOIN`), campo ausente o `null` en el documento, y `0` válido (por ejemplo, áreas o conteos en cero).
- **Resultado esperado:** Atributos de `garage`, `pool`, `bsmt` y `misc` alineados por `PID` sobre el universo de 2,930 propiedades, sin multiplicar ni perder inmuebles.
- **Validación:** Comprobación de `0` `PID` duplicados y `0` documentos sin `PID` en cada colección, más verificación de cobertura (`2,773/2,930` en `garage`, `13/2,930` en `pool`, `2,851/2,930` en `bsmt` y `106/2,930` en `misc`).

### Regla 4: Integración final hacia el conjunto de salida (`salida.csv`)
- **Origen:** Universo base de 2,930 propiedades integrado con `saleproperty`, `floordetail` agregado, catálogos relacionales y colecciones de MongoDB.
- **Operación:** Unión secuencial mediante `LEFT JOIN` por `PID` y consolidación de las columnas requeridas para la salida analítica.
- **Tratamiento de faltantes:** Preservación de todas las filas de la tabla izquierda (`2,930` propiedades) aunque no exista coincidencia en colecciones de cobertura parcial o en campos opcionales.
- **Resultado esperado:** Conjunto integrado con 2,930 filas (`1:1` por `PID`) y los campos definidos de propiedades, venta, distribución, catálogos y características complementarias.
- **Validación:** Conteo final de 2,930 registros, `0` `PID` duplicados en la salida y cotejo de `PID` únicos antes y después del ensamblaje.

### 5.1 Área habitable

- **Campos de entrada:** `1st Flr SF`, `2nd Flr SF` y `Low Qual Fin SF`.
- **Expresión utilizada en ADF:** `{1st Flr SF}+{2nd Flr SF}+{Low Qual Fin SF}` (en *Columnas Derivada* -> `GrLivArea`).
- **Tratamiento de valores no numéricos o ausentes:** Se evalúan los valores nulos, faltantes o no numéricos en cada campo de área de piso para evitar resultados inconsistentes o pérdidas de información al sumar, aplicando manejo de nulos/ceros según corresponda en el flujo.
- **Comprobación por fila:** Se valida registro a registro (por `PID`) que el valor de `GrLivArea` corresponda exactamente a la suma de `1st Flr SF`, `2nd Flr SF` y `Low Qual Fin SF` de esa propiedad, y no únicamente mediante un promedio o total agregado del conjunto de datos.

### 5.2 Habitaciones y baños

- **Campos agregados:** `Bedrooms` (a partir de `bedrooms`), `Full Bath` (a partir de `Full Bath`) y `Half Bath` (a partir de `Half Bath`), agrupados por `pid` en la transformación `aggregateflordetail` dentro de `dataflowSalida final`.
- **Función empleada:** Suma (`sum(bedrooms)`, `sum({Full Bath})` y `sum({Half Bath})`.
- **Momento en que se ejecuta la agregación:** Se ejecuta directamente sobre la secuencia entrante `floordetail` (seguida de `selectflordetail`) **antes** de realizar el `LEFT JOIN` contra `amesdbtemp` y las demás fuentes, evitando que la granularidad por piso multiplique las filas del universo de propiedades.
- **Cardinalidad antes y después:** Antes de la agregación, `floordetail` presenta cardinalidad `1:N` respecto a `pid` (4,182 registros desagregados por piso para 2,930 `pid` únicos); después de ejecutar `aggregateflordetail`, la cardinalidad pasa a `1:1` (2,930 filas consolidadas, una por `pid`).
- **Comparación de una muestra de `PID` con la fuente:** Al contrastar propiedades de múltiples niveles en la tabla origen `floordetail` frente a la salida de `aggregateflordetail` mediante la vista previa de datos, se verifica que los valores individuales de dormitorios y baños registrados por piso se suman exactamente en un único registro por `pid` sin duplicar ni omitir propiedades.

### 5.3 Fecha de venta

- **Tipo de dato original:** Campo `Sale Date` proveniente de `saleproperty` (que al evaluarse dinámicamente en el flujo de datos mediante `byName('Sale Date')` se convierte explícitamente a tipo temporal para extraer sus componentes).
- **Funciones utilizadas:**
  - **Mes (`MoSold`):** `month(toTimestamp(byName('Sale Date')))`, convirtiendo el valor a marca de tiempo (`toTimestamp`) y extrayendo el número de mes (`month`).
  - **Año (`YrSold`):** `year(toDate(byName('Sale Date')))`, convirtiendo el valor a fecha (`toDate`) y extrayendo el año (`year`).
- **Comprobación contra registros de la fuente:** Se contrastaron registros de la fuente `saleproperty` frente a los valores derivados de `MoSold` y `YrSold` (mediante vista previa de datos y validación de registros), verificando que el mes y el año extraídos coinciden con la fecha de venta original de cada propiedad sin desfasajes ni pérdidas de registros.

### 5.4 Fecha de remodelación

- **Detección de ausencia y sustitución:** En *Columnas Derivada* (`YearRemodAdd`) se evalúa si `Year Remod/Add` está ausente o nulo mediante `isNull(byName('Year Remod/Add'))`[span_1]. Cuando es nulo, se sustituye por el año de construcción mediante `byName('Year Built')`; en caso contrario, se conserva `byName('Year Remod/Add'): `iif(isNull(byName('Year Remod/Add')), byName('Year Built'), byName('Year Remod/Add')).
- **Evidencia:** Se documenta la regla condicional implementada en el Generador de expresiones de flujo de datos de Azure Data Factory para distinguir la rama cuando el valor de remodelación es nulo y se sustituye por `Year Built`, frente a la rama en la que se conserva el valor presente en `Year Remod/Add`.

![Expresión de columna derivada YearRemodAdd en Azure Data Factory](docs/Capturas_de_pantalla/Año_remodelacion.png)


### 5.5 Variables de calidad y catálogos

- **Tabla de referencia:** Se emplean las tablas de catálogo de PostgreSQL en Neon (`mssubclass` con 16 registros, `mszoning` con 8 registros y `typequality` con 5 registros) para homologar códigos/identificadores de clasificación y escalas de calidad o condición.
- **Campos de unión:** Los cruces se realizan relacionando el código o identificador de cada catálogo (`code` / `id`) con su atributo correspondiente en las tablas de propiedades/características, manteniendo `PID` / `pid` como identificador de la propiedad en el flujo integrado.
- **Cardinalidad:** La relación entre el universo de propiedades (`2,930` `PID` únicos) y cada tabla de referencia es `N:1` (múltiples propiedades pueden apuntar a un mismo código de catálogo).
- **Tratamiento de códigos sin correspondencia:** Se verificó previamente que no existieran códigos huérfanos sin correspondencia en los catálogos, y se utilizan uniones por la izquierda (`LEFT JOIN`) para que, ante cualquier código ausente o no mapeado, se conserve la fila de la propiedad en el universo de `2,930` `PID` sin perder registros ni duplicarlos.
- **Comprobación por `PID`:** Se revisaron registros específicos por `PID` contrastando el código o identificador original frente al valor estandarizado obtenido tras el cruce con la tabla de referencia, confirmando la correspondencia exacta por propiedad y la preservación del conteo total de `2,930` `PID`.

### 5.6 Datos ausentes de MongoDB

- **Regla general para variables cualitativas y numéricas:** En la transformación `transformaciondenulos` (*Columnas Derivada*), las variables cualitativas ausentes o nulas (como `Bsmt Cond`) se asignan a `'NA'` mediante `iif(isNull({Bsmt Cond}), toString('NA'), toString({Bsmt Cond})), mientras que las variables numéricas ausentes o nulas (como `GrLivArea` y campos de áreas/capacidades/años asociados) se asignan a `'0'` mediante `iif(isNull(<campo>), toString('0'), toString(<campo>)).
- **Cuando falta el documento completo:** Dado que las colecciones de MongoDB tienen cobertura parcial respecto a las 2,930 propiedades, el `LEFT JOIN` sobre `PID` deja sin coincidencia a las propiedades sin ese elemento; en esos casos, los campos cualitativos toman `'NA'` y los numéricos toman `'0'`, conservando las 2,930 propiedades en el universo integrado.
- **Cuando falta un campo dentro de un documento existente:** Si la propiedad tiene documento pero omite un campo o viene nulo (`isNull(...)` verdadero), se aplica `'NA'` en cualitativos o `'0'` en numéricos, sin perder el resto de atributos presentes.
- **Conservación de un `0` originalmente válido:** Cuando el campo ya contiene un cero o un valor presente (`isNull(...)` falso), la expresión `iif` toma la rama falsa y conserva el valor original sin alterarlo ni confundirlo con un fallo del flujo.

![Regla de nulos para variable cualitativa Bsmt Cond en transformaciondenulos](docs/Capturas_de_pantalla/nulos_faltantes_1.png)
![Regla de nulos para variable numérica GrLivArea en transformaciondenulos](docs/Capturas_de_pantalla/nulos_faltantes_2.png)

### 5.7 Transformaciones opcionales

- **`Neighborhood`:** Se conservan los valores originales de la fuente sin conversión a códigos (decisión de diseño del flujo, sin que ello represente un error de procesamiento).
- **`Condition`:** Se conservan los valores originales de la fuente sin conversión a códigos.
- **`Lot Shape`:** Se conservan los valores originales de la fuente sin conversión a códigos.

## 6. Implementación en Azure Data Factory

- **Linked services utilizados (sin parámetros sensibles):** Se emplean `NeonConn` (PostgreSQL en Neon), `MongoConn` (MongoDB Atlas) y `BlobStorage_Conn` (Azure Blob Storage), además de las referencias vinculadas del proyecto (`amesproperty`, `ClientesPostgreSQL`), omitiendo cadenas de conexión, contraseñas o credenciales sensibles.
- **Datasets de entrada y salida:** Como entradas se utilizan las tablas de PostgreSQL (`amesdbtemp`, `floordetail`, `saleproperty`, `mssubclass`, `mszoning`, `typequality`) y las fuentes de MongoDB/almacenamiento (`bsmt`, `garage`, `misc`, `pool` y sus *datasets* asociados); como salida se emplean los *datasets* CSV (`CSVSalida`, `Salidacsv`, `Salidcsv`) asociados a la salida consolidada.
- **Pipelines y Data Flows:** En `pipeline/` se encuentran `pipeline1` (`pipeline1.json`) y `pipelineSalidacsv` (`pipelineSalidacsv.json`, con la actividad `Data flowfinal` de tipo `ExecuteDataFlow` sobre `dataflowSalida final` con cómputo `General` de 8 núcleos), mientras que en `dataflow/` se implementa `dataflowSalida final` (con pasos como `aggregateflordetail`, `joinamesdbtemp`, `joinfloordetail`, `selectflordetail`, `joinsaleproperty`, `selectgarage`, `joingarage`, `selectpool`, columnas derivadas y `transformaciondenulos`).
- **Dependencias entre actividades:** En `pipeline1.json` las actividades parten con `dependsOn: []` según la secuencia definida en el *pipeline*; dentro de `dataflowSalida final`, `floordetail` se agrega por `pid` (`aggregateflordetail`) antes de los cruces con las propiedades para evitar multiplicación de filas (`1:N` a `1:1`) antes de las columnas derivadas y el manejo de nulos.
- **Transformaciones principales:** Cálculo de área habitable (`GrLivArea`), agregación de habitaciones y baños (`Bedrooms`, `Full Bath`, `Half Bath`), extracción de mes y año de venta (`MoSold`, `YrSold`), sustitución condicional de fecha de remodelación (`YearRemodAdd`), homologación con catálogos y tratamiento de valores ausentes en MongoDB (`'NA'` en cualitativos y `'0'` en numéricos, conservando valores válidos).
- **Configuración del sink de `salida.csv`:** En `dataflowSalida final`, el *sink* `Receptor` apunta al *dataset* `CSVSalida` (`DelimitedText`), vinculado a `amesproperty` (`AzureBlobStorageLocation`) en el contenedor `amesdata` con el archivo `Salidafinalcsv`, configurado con delimitador de coma (`,`), primera fila como encabezado (`firstRowAsHeader: true`), comillas dobles (`"`) y carácter de escape (`\`).
- **Forma de ejecución y monitoreo:** [Pendiente de confirmar con los detalles de ejecución/monitoreo de Lady en ADF].
- **Incidencias y ajustes técnicos:** [Pendiente de confirmar si hubo reintentos, cambios de particiones, ajustes de tipos o errores de conector/expresión resueltos durante la implementación].



### Evidencias de Azure Data Factory

- <span style="color: red;">[Completar con la explicación de qué representa y qué permite verificar cada captura enlazada en esta sección, distinguiendo el panorama general del flujo y las evidencias legibles de expresiones, agregaciones y uniones].</span>

## 7. Validación de salida.csv

- **Estrategia de validación e interpretación:** La validación se ejecutó mediante el *notebook* `notebooks/validar_salida_ames.ipynb` sobre `salida.csv` (28 pruebas en el detalle y 7 criterios resumidos)[span_4](start_span)[span_4](end_span)[span_5](start_span)[span_5](end_span). La interpretación distingue entre las comprobaciones aprobadas —dimensiones `2930 x 81`, `PID` válido y único, encabezados exactos en `snake_case` sin duplicados ni espacios, reglas de faltantes/nulos, transformaciones obligatorias/opcionales y cardinalidades/valores aprobados en MongoDB— y las diferencias puntuales en estado `ERROR` (`Códigos de calidad derivados de TypeQuality` con diferencias desde `'exter_cond'` y `Valores de bsmt por PID` con diferencias desde `'bsmt_qual'`), registrando abiertamente el estado real observado.
- **Cantidad de filas y columnas observada:** Se observaron `2,930` filas y `81` columnas (`2930 x 81`), aprobadas en el detalle de pruebas del *notebook*.
- **Convención de nombres elegida:** Se aplicó `snake_case` (conservando siglas como `PID` en mayúsculas), verificándose encabezados exactos, sin duplicados y sin espacios.
- **Verificación del orden de los 81 campos:** Se contrastó el archivo contra la especificación de `81` campos (`posición` 1 a 81 en `validar_salida_ames.ipynb`), con dimensiones `2930 x 81` aprobadas.
- **Unicidad y cobertura de `PID`:** La prueba de `PID` válido y único resultó aprobada sobre las `2,930` filas.
- **Faltantes y marcadores `'NA'` o `'0'`:** Las comprobaciones de ausencia de nulos (marcadores de faltantes, compatibilidad de tipos y marcadores, y espacios alrededor de valores) resultaron aprobadas en `validar_salida_ames.ipynb`.
- **Resultados de las transformaciones obligatorias:** Los criterios `4. Transformaciones obligatorias` (incluyendo `Gr Liv Area por fila`) y `5. Transformaciones opcionales` resultaron aprobados en el *notebook*.
- **Validaciones contra fuentes disponibles:** En MongoDB se aprobaron las cardinalidades y valores por `PID` de `garage`, `pool` y `misc`, así como la cardinalidad de `bsmt` (sin `PID` duplicados en los documentos revisados). En `Códigos de calidad derivados de TypeQuality` (ejemplos de `PID`: `1007100110`, `526301100`, `526302030`, con diferencias desde `'exter_cond'`) y en `Valores de bsmt por PID` (ejemplos de `PID`: `527107210`, `527110080`, `527158020`, con diferencias desde `'bsmt_qual'`) se reportaron diferencias en estado `ERROR`.
- **Errores encontrados y correcciones realizadas:** Se identificaron en estado `ERROR` las pruebas `Códigos de calidad derivados de TypeQuality` (criterio 6, con ejemplos de `PID` como `1007100110`, `526301100` y `526302030`) y `Valores de bsmt por PID` (criterio 7, con ejemplos de `PID` como `527107210`, `527110080` y `527158020`).
- **Resultado de la última ejecución del pipeline:** [Completar con el estado de la última ejecución de `pipelineSalidacsv` / `dataflowSalida final` en ADF]

| Verificación | Método | Resultado observado | Estado | Evidencia o corrección |
|---|---|---|---|---|
| Cantidad de filas y columnas | `notebooks/validar_salida_ames.ipynb` | `2930 x 81` (`2,930` filas, `81` columnas) | Aprobado | *Detalle de pruebas* (`Carga de salida.csv`, `Dimensiones 2930 x 81`) |
| Convención de nombres | `notebooks/validar_salida_ames.ipynb` | `snake_case`, sin duplicados ni espacios | Aprobado | *Detalle de pruebas* (`3. Nombres de columnas`) |
| Orden de los 81 campos | `notebooks/validar_salida_ames.ipynb` | Estructura de `81` campos verificada (`2930 x 81`) | Aprobado | Especificación de 81 campos y *Detalle de pruebas* |
| Unicidad y cobertura de `PID` | `notebooks/validar_salida_ames.ipynb` | `PID` válido y único en `2,930` filas | Aprobado( | *Detalle de pruebas* (`PID válido y único`) |
| Faltantes (`'NA'` y `'0'`) | `notebooks/validar_salida_ames.ipynb` | Marcadores, compatibilidad de tipos y espacios validados | Aprobado | *Detalle de pruebas* (`2. Ausencia de nulos`) |
| Transformaciones obligatorias | `notebooks/validar_salida_ames.ipynb` | Transformaciones obligatorias y opcionales aprobadas (`Gr Liv Area por fila`) | Aprobado | *Resumen* y *Detalle de pruebas* (`4. Transformaciones obligatorias`) |
| MongoDB (`garage`, `pool`, `misc` y cardinalidad `bsmt`) | `notebooks/validar_salida_ames.ipynb` | Cardinalidades y valores de `garage`, `pool`, `misc` y cardinalidad de `bsmt` aprobados (sin `PID` duplicados) | Aprobado | *Detalle de pruebas* (criterio `7. Extracción de MongoDB`, filas 20–24 y 26–27) |
| Calidad (`TypeQuality`) y valores de `bsmt` por `PID` | `notebooks/validar_salida_ames.ipynb` | `ERROR` en `Códigos de calidad derivados de TypeQuality` (desde `'exter_cond'`) y `Valores de bsmt por PID` (desde `'bsmt_qual'`) | Error | *Detalle de pruebas* (filas 19 y 25; `ejemplos_PID` registrados); revisar, corregir y reejecutar |

