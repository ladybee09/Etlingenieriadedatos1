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
