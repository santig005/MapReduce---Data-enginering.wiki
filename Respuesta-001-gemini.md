¡Absolutamente! Este es un proyecto excelente para que los estudiantes se sumerjan en el mundo del procesamiento distribuido. Actuaré como su consultor de Big Data y arquitecto de soluciones en la nube para guiarles en este viaje.

Aquí tienen una guía exhaustiva y paso a paso para abordar el "Trabajo 3 – Procesamiento distribuido con MapReduce".

## Guía Exhaustiva para el Proyecto MapReduce con Hadoop y AWS EMR

**¡Hola equipo!** Este proyecto es una oportunidad fantástica para aplicar los conceptos de sistemas distribuidos y Big Data que han aprendido. Vamos a desglosarlo para que puedan no solo cumplir con los requisitos, sino también comprender profundamente cada componente.

### 1. Comprensión Profunda del Proyecto y Caso de Uso Ilustrativo

#### 1.1. Clarificación del Alcance y Entregables Críticos

Basado en el PDF, los puntos clave son:

*   **Objetivo Principal:** Implementar un flujo batch completo: Obtención de datos -> Carga a HDFS -> Procesamiento con MapReduce -> Salida y consulta de resultados vía API.
*   **Tecnologías Centrales:** Hadoop (HDFS, MapReduce), Amazon EMR.
*   **Entregables Críticos:**
    1.  **Repositorio GitHub:**
        *   Código MapReduce (.java o .py con MRJOB).
        *   Scripts de carga a HDFS (si se usan).
        *   Ejemplos de archivos de entrada y salida.
        *   Código de la API para visualización.
        *   README.md claro con instrucciones de ejecución.
    2.  **Video de Sustentación (máx. 10 min):** Explicando datos, carga, MapReduce y resultados.
    3.  **Sustentación (opcional):** Prepararse para una posible presentación.
*   **Criterios de Éxito:**
    *   Un flujo funcional completo demostrado.
    *   Al menos un job MapReduce significativo (agregación, filtrado, conteo, etc.).
    *   Uso de HDFS como sistema de almacenamiento principal durante el procesamiento.
    *   Resultados exportados a CSV y servidos vía API.
    *   Comprensión clara de los fundamentos de MapReduce y HDFS.

#### 1.2. Propuesta de Caso de Uso Concreto: Análisis de Productos de E-commerce con "Fake Store API"

De las fuentes sugeridas, **Fake Store API** es excelente para empezar por su simplicidad y la estructura JSON de sus datos.

*   **Fuente de Datos:** Fake Store API (https://fakestoreapi.com/products)
*   **Pregunta de Negocio/Insight a Buscar:**
    *   ¿Cuál es el precio promedio de los productos por categoría?
    *   ¿Cuántos productos hay en cada categoría?
    *   (Opcional avanzado) ¿Cuáles son los productos mejor calificados (rating > 4.5) por categoría?
*   **Datos Específicos a Utilizar:**
    Del endpoint `/products`, obtendremos una lista de productos en formato JSON. Cada producto tiene campos como: `id`, `title`, `price`, `description`, `category`, `image`, `rating` (que tiene `rate` y `count`). Nos enfocaremos en `price` y `category` para el análisis principal.
*   **Resultados Esperados del Job MapReduce:**
    Un archivo (o varios archivos `part-r-xxxxx`) donde cada línea represente una categoría y contenga:
    *   `Categoría <TAB> PrecioPromedio <TAB> ConteoDeProductos`
    *   Ejemplo: `electronics <TAB> 392.48 <TAB> 6`
*   **Interés de Visualización vía API:**
    La API podría tener un endpoint (ej: `/api/category_stats`) que devuelva estos resultados en formato JSON, los cuales podrían ser consumidos por una tabla simple en una página web o por otra aplicación.

Este caso de uso es suficientemente simple para un primer proyecto MapReduce, pero significativo porque involucra agregación (promedio, conteo) y agrupación (por categoría).

### 2. Stack Tecnológico y Plataformas Recomendadas

*   **Entorno Hadoop en la Nube: Amazon EMR**
    *   **Justificación:** EMR (Elastic MapReduce) es un servicio gestionado de AWS que simplifica la ejecución de frameworks de Big Data como Hadoop. Se encarga del aprovisionamiento de clústeres, configuración, y ofrece integración nativa con S3. Perfecto para evitar la complejidad de instalar y configurar un clúster Hadoop manualmente. Con sus créditos de AWS, es ideal.
*   **Configuración de EMR:**
    *   **Versión de EMR:** Una reciente estable (e.g., `emr-6.9.0` o superior).
    *   **Aplicaciones a Instalar:** `Hadoop` (asegúrate que YARN y HDFS estén incluidos). Si usas Python con MRJOB, no necesitas instalar nada extra para Python en el clúster EMR si eliges una AMI que ya incluya Python 3.
    *   **Tipos de Instancias:**
        *   **Master Node:** 1 instancia `m5.xlarge` (o similar, de propósito general).
        *   **Core Nodes (donde corren los DataNodes y NodeManagers):** 2 instancias `m5.xlarge`. Para un proyecto de esta escala, es suficiente. Si el dataset fuera muy grande, se podría considerar `r5.xlarge` por más RAM.
        *   **Task Nodes (opcional):** Para este proyecto, probablemente no sean necesarios. Se pueden añadir si se necesita más capacidad de cómputo sin añadir almacenamiento HDFS.
    *   **Costo-efectividad:** Usen instancias bajo demanda. ¡**MUY IMPORTANTE: Apaguen el clúster EMR cuando no lo estén usando para no gastar sus créditos!**
*   **Lenguaje para MapReduce: Python con MRJOB**
    *   **Análisis:**
        *   **Java (Nativo):** Más verboso, requiere compilación a JAR. Ofrece control más granular y es el lenguaje "nativo" de Hadoop. Curva de aprendizaje más pronunciada para el boilerplate de MapReduce.
        *   **Python con MRJOB:** Simplifica mucho el desarrollo de MapReduce. MRJOB es una librería Python que permite escribir Mappers y Reducers en Python y ejecutarlos en Hadoop. Menor curva de aprendizaje si ya conocen Python. Maneja la interacción con Hadoop Streaming.
    *   **Recomendación:** **Python con MRJOB.** Es más rápido para desarrollar, más fácil de depurar para este tipo de proyecto, y el PDF lo permite explícitamente. Aprenderán los conceptos de Map (mapeo), Reduce (reducción), y el flujo de datos igualmente bien.
*   **Almacenamiento:**
    *   **Amazon S3:**
        *   Para *staging* de los datos de entrada (JSON descargado).
        *   Para almacenar los resultados finales (CSV exportado).
        *   Para almacenar los scripts de MapReduce (el `.py` de MRJOB).
    *   **HDFS (dentro de EMR):**
        *   Sistema de archivos principal *durante* el procesamiento MapReduce. El clúster EMR lo usa para leer los datos de entrada (que puede copiar desde S3) y escribir los datos intermedios y finales del job. Es efímero: se pierde cuando el clúster EMR se termina, por eso los resultados finales se copian a S3.
*   **API para Resultados: Flask**
    *   **Análisis:**
        *   **Flask:** Micro-framework web para Python. Muy ligero, fácil de aprender y rápido para montar APIs sencillas.
        *   **FastAPI:** Framework moderno, de alto rendimiento, basado en type hints de Python. Excelente, pero quizás un poco más de lo necesario para una "pequeña API" que solo sirve un CSV.
    *   **Recomendación:** **Flask.** Por su simplicidad y rapidez de desarrollo para este caso de uso específico.
*   **Herramientas de Desarrollo Adicionales:**
    *   **IDE:**
        *   **VS Code:** Excelente para Python, con buenas extensiones (Python, Pylance).
    *   **AWS CLI:** Indispensable para interactuar con AWS (S3, EMR) desde la línea de comandos. Configúrenlo con sus credenciales.
    *   **Cliente SSH:** Para conectarse al nodo maestro del clúster EMR si necesitan depurar o ejecutar comandos directamente (e.g., PuTTY en Windows, Terminal en macOS/Linux).

### 3. Diseño de la Arquitectura de la Solución

#### 3.1. Diagrama Conceptual

```
+-------------------+      +-------------------+      +----------------------+      +-------------------+      +---------+      +----------+
|   Fuente de Datos |----->|  Amazon S3 (Raw)  |----->|   Amazon EMR Cluster |----->| Amazon S3 (Results)|----->|   API   |----->|  Usuario |
| (Fake Store API)  |      | (products.json)   |      | (HDFS, MapReduce Job)|      | (results.csv)     |      | (Flask) |      | (Navegador)|
+-------------------+      +-------------------+      +----------------------+      +-------------------+      +---------+      +----------+
                                                            |      ^
                                                            |      | (Logs, Monitoring)
                                                            +------+
                                                         CloudWatch
```

#### 3.2. Flujo de Datos Detallado

1.  **Obtención de Datos (Manual):**
    *   Ustedes (los estudiantes) acceden a `https://fakestoreapi.com/products` usando un navegador o una herramienta como `curl`.
    *   Guardan la respuesta JSON en un archivo local (e.g., `products.json`).
2.  **Carga a Staging en S3:**
    *   Usan AWS CLI o la consola de AWS para subir `products.json` a un bucket de S3 (e.g., `s3://su-bucket-nombre/proyecto-mr/input/products.json`).
3.  **Inicio del Clúster EMR y Copia a HDFS:**
    *   Lanzan un clúster EMR con Hadoop y Python.
    *   El script de MapReduce (MRJOB) o un paso de EMR puede configurarse para leer directamente desde S3 (EMRFS se encarga de esto), o pueden explícitamente copiar el archivo de S3 a HDFS en el clúster EMR (e.g., `hdfs dfs -cp s3://su-bucket-nombre/proyecto-mr/input/products.json /user/hadoop/input/`).
4.  **Procesamiento con MapReduce (en EMR):**
    *   Envían el job MRJOB al clúster EMR.
    *   **Fase Map:** Cada tarea Map lee fragmentos del archivo `products.json` de HDFS (o S3 vía EMRFS). Por cada producto, extrae `category` y `price`. Emite pares intermedios `(category, (price, 1))`. El `1` es para ayudar a contar.
    *   **Fase Shuffle & Sort:** Hadoop agrupa todos los pares intermedios por clave (`category`) y los envía a las tareas Reduce correspondientes.
    *   **Fase Reduce:** Cada tarea Reduce recibe una `category` y una lista de tuplas `(price, 1)` para esa categoría. Calcula la suma total de precios y el conteo total de productos. Emite el resultado final: `(category, (precio_promedio, conteo_productos))`.
5.  **Salida de Resultados a HDFS y luego a S3:**
    *   El job MapReduce escribe sus archivos de salida (e.g., `part-r-00000`) en un directorio de HDFS especificado (e.g., `/user/hadoop/output/category_analysis`).
    *   Estos archivos se copian de HDFS a un bucket de S3 para persistencia y fácil acceso (e.g., `s3://su-bucket-nombre/proyecto-mr/output/category_analysis/`). Pueden concatenarlos en un solo archivo CSV en S3.
6.  **Consulta de Resultados vía API:**
    *   La aplicación Flask (ejecutándose localmente para la demo, o en una pequeña instancia EC2 si quieren ir más allá) tiene un endpoint.
    *   Cuando se accede a este endpoint, la API lee el archivo CSV de resultados desde S3 (o una copia local), lo procesa y lo devuelve como JSON o lo renderiza en una tabla HTML simple.

### 4. Plan de Trabajo Detallado Paso a Paso

#### Etapa 1: Obtención de Datos (Manual)

1.  **Selección:** Ya elegimos Fake Store API: `https://fakestoreapi.com/products`.
2.  **Descarga:**
    *   Abran un navegador y vayan a `https://fakestoreapi.com/products`. Copien todo el texto JSON.
    *   Péguenlo en un editor de texto y guárdenlo como `products.json`.
    *   O, desde la terminal:
        ```bash
        curl "https://fakestoreapi.com/products" -o products.json
        ```
3.  **Inspección:** Abran `products.json` para familiarizarse con la estructura. Verán que es una lista de objetos JSON, cada uno representando un producto.
    ```json
    [
      {
        "id": 1,
        "title": "Fjallraven - Foldsack No. 1 Backpack, Fits 15 Laptops",
        "price": 109.95,
        "description": "Your perfect pack for everyday use and walks in the forest. Stash your laptop (up to 15 inches) in the padded sleeve, your everyday",
        "category": "men's clothing",
        "image": "https://fakestoreapi.com/img/81fPKd-2AYL._AC_SL1500_.jpg",
        "rating": {"rate": 3.9, "count": 120}
      },
      // ... más productos
    ]
    ```
4.  **Pre-procesamiento Mínimo:** Este JSON es una lista de objetos. Para MapReduce, es más fácil si cada línea es un objeto JSON independiente. La mayoría de los frameworks (incluyendo MRJOB leyendo JSON) pueden manejar una lista de objetos, pero si no, podrían necesitar un script simple para convertir `[{}, {}, ...]` a:
    ```
    {}
    {}
    ...
    ```
    MRJOB debería poder manejar el formato de lista de JSON directamente con `self. slechts(json.loads(line))` si se le pasa el archivo como texto, o si se usa un protocolo de entrada JSON. Sin embargo, la forma más común es un objeto JSON por línea.
    *Una forma sencilla de convertirlo:*
    ```python
    # convert_to_json_lines.py
    import json
    with open('products.json', 'r') as f_in, open('products_lines.json', 'w') as f_out:
        data = json.load(f_in)
        for item in data:
            f_out.write(json.dumps(item) + '\n')
    ```
    Luego usarían `products_lines.json`. **Para MRJOB, es más fácil si cada línea es un objeto JSON válido.**

#### Etapa 2: Carga a HDFS (en Amazon EMR)

1.  **Crear un Bucket S3:**
    *   Vayan a la consola de AWS -> S3 -> Crear bucket. Elijan un nombre único (e.g., `eafit-st0263-equipoXX-proyecto`) y una región.
    *   Creen carpetas dentro del bucket: `input/`, `output/`, `scripts/`, `logs/`.
2.  **Subir Datos a S3:**
    *   Usando la consola de AWS S3, suban `products_lines.json` a `s3://su-bucket-nombre/proyecto-mr/input/products_lines.json`.
    *   O usando AWS CLI:
        ```bash
        aws s3 cp products_lines.json s3://su-bucket-nombre/proyecto-mr/input/products_lines.json
        ```
3.  **Lanzar Clúster EMR:**
    *   Vayan a la consola de AWS -> EMR -> Crear clúster.
    *   **Configuración avanzada:**
        *   **Software:** Elijan una release de EMR (e.g., `emr-6.9.0`), seleccionen `Hadoop`.
        *   **Hardware:** 1 Master `m5.xlarge`, 2 Core `m5.xlarge`.
        *   **Pasos (Steps):** Aquí es donde ejecutarán su job MapReduce. Lo haremos más adelante.
        *   **Seguridad y Acceso:** Asegúrense que el rol de EC2 para el clúster EMR (`EMR_EC2_DefaultRole`) tenga permisos para acceder a S3 (generalmente lo tiene por defecto). Necesitarán un par de claves EC2 para SSH si quieren acceder al nodo maestro.
        *   **Bootstrap Actions (Opcional):** Si necesitaran instalar librerías Python específicas, podrían usar una acción de bootstrap. Para MRJOB básico, usualmente no es necesario.
    *   Lancen el clúster. Tardará unos minutos en estar en estado "Waiting".
4.  **Carga de S3 a HDFS (Opcional, si MRJOB no lee directo de S3):**
    *   MRJOB puede leer directamente de S3 (e.g., `s3://su-bucket-nombre/proyecto-mr/input/products_lines.json`). Esto es lo más sencillo.
    *   Si por alguna razón necesitaran copiarlo a HDFS primero:
        *   Conéctense al nodo maestro de EMR vía SSH (la IP pública está en la consola de EMR).
        *   Ejecuten:
            ```bash
            # Crear directorio en HDFS
            hdfs dfs -mkdir -p /user/hadoop/input/fakestore

            # Copiar de S3 a HDFS
            hdfs dfs -cp s3://su-bucket-nombre/proyecto-mr/input/products_lines.json /user/hadoop/input/fakestore/
            ```
    *   **Mejor Práctica para Directorios HDFS:** Usen rutas como `/user/hadoop/proyecto_nombre/input` y `/user/hadoop/proyecto_nombre/output`.

#### Etapa 3: Procesamiento con MapReduce

1.  **Estructura del Programa MRJOB (Python):**
    Creen un archivo `fakestore_analysis_mrjob.py`:

    ```python
    # fakestore_analysis_mrjob.py
    from mrjob.job import MRJob
    from mrjob.step import MRStep
    import json

    class MRAveragePricePerCategory(MRJob):

        def steps(self):
            return [
                MRStep(mapper=self.mapper_get_category_price,
                       reducer=self.reducer_calculate_avg_price_count)
            ]

        def mapper_get_category_price(self, _, line):
            """
            Mapper: Lee cada línea (producto JSON), emite (categoría, (precio, 1))
            El '1' es para facilitar el conteo en el reducer.
            """
            try:
                product = json.loads(line)
                category = product.get('category')
                price = float(product.get('price')) # Asegurarse que el precio es un número

                if category and price is not None:
                    yield category, (price, 1)
            except (json.JSONDecodeError, ValueError, TypeError) as e:
                # Opcional: Contar errores o líneas malformadas
                # self.increment_counter('errors', 'mapper_decode_error', 1)
                pass # Ignorar líneas que no se pueden procesar

        def reducer_calculate_avg_price_count(self, category, prices_and_counts):
            """
            Reducer: Para cada categoría, calcula el precio total y el conteo total.
            Luego emite (categoría, (precio_promedio, conteo_total)).
            """
            total_price = 0
            total_count = 0
            for price, count_one in prices_and_counts:
                total_price += price
                total_count += count_one
            
            if total_count > 0:
                average_price = total_price / total_count
                # MRJOB por defecto emite Clave <TAB> Valor (donde Valor es repr(tupla))
                # Para un CSV más limpio, podríamos formatear la salida aquí
                # o usar un protocolo de salida diferente.
                # Por ahora, dejaremos el formato estándar de MRJOB.
                yield category, (average_price, total_count)
            # else:
                # Opcional: manejar categorías sin productos válidos
                # yield category, (0, 0)

    if __name__ == '__main__':
        MRAveragePricePerCategory.run()
    ```

2.  **Lógica del Mapper y Reducer (explicada arriba en el código).**
    *   **Mapper:** Procesa cada producto, extrae categoría y precio, emite `(categoría, (precio, 1))`.
    *   **Reducer:** Recibe todos los `(precio, 1)` para una `categoría`, suma los precios, suma los `1`s (para contar), calcula el promedio, y emite `(categoría, (promedio, conteo))`.

3.  **Tipos de Datos:**
    *   Clave intermedia: `category` (string)
    *   Valor intermedio: `(price, 1)` (tupla de float, int)
    *   Clave final: `category` (string)
    *   Valor final: `(average_price, total_count)` (tupla de float, int)

4.  **Compilación y Empaquetado:** Para Python/MRJOB, no hay compilación. Solo necesitan el archivo `.py`.

5.  **Ejecución en EMR:**
    *   **Subir el script MRJOB a S3:**
        ```bash
        aws s3 cp fakestore_analysis_mrjob.py s3://su-bucket-nombre/proyecto-mr/scripts/fakestore_analysis_mrjob.py
        ```
    *   **Añadir un "Step" al clúster EMR (desde la consola de EMR o AWS CLI):**
        *   **Tipo de Step:** `Custom JAR` (aunque es un script Python, así se invoca Hadoop Streaming que MRJOB usa).
        *   **Nombre del Step:** `FakeStoreCategoryAnalysis`
        *   **JAR location:** `command-runner.jar` (esto es un script provisto por AWS para ejecutar comandos)
        *   **Argumentos:** Esta es la parte clave.
            ```
            bash -c "source /etc/profile && \
            python s3://su-bucket-nombre/proyecto-mr/scripts/fakestore_analysis_mrjob.py \
            -r emr \
            --output-dir hdfs:///user/hadoop/output/fakestore_category_analysis \
            s3://su-bucket-nombre/proyecto-mr/input/products_lines.json"
            ```
            *   `bash -c "..."`: Para asegurar que el entorno Python esté bien configurado.
            *   `python s3://.../fakestore_analysis_mrjob.py`: Ruta S3 al script MRJOB. EMR lo descargará.
            *   `-r emr`: Le dice a MRJOB que se ejecute en modo EMR.
            *   `--output-dir hdfs:///user/hadoop/output/fakestore_category_analysis`: Directorio de salida en HDFS. **Importante:** Este directorio NO debe existir antes de ejecutar el job. Hadoop lo creará.
            *   `s3://su-bucket-nombre/proyecto-mr/input/products_lines.json`: Archivo de entrada en S3. MRJOB lo leerá.

        *   **Acción si falla:** `Continue` o `Terminate cluster` (para desarrollo, `Continue` es mejor).
    *   Añadan el step. EMR comenzará a ejecutarlo.

6.  **Monitoreo y Depuración:**
    *   **Consola de EMR:** La sección "Steps" muestra el progreso (Pending, Running, Completed, Failed).
    *   **Logs:** Si un step falla, hagan clic en los enlaces de logs (stdout, stderr, controller, syslog). Son cruciales para depurar. Estarán en S3, en la carpeta de logs que configuraron al crear el clúster.
    *   **YARN UI:** Pueden acceder a la interfaz de YARN ResourceManager a través de un túnel SSH para ver detalles de las aplicaciones MapReduce, logs de mappers/reducers individuales. Busquen "View All" en Application User Interfaces en la consola de EMR.

#### Etapa 4: Salida y Consulta de Resultados

1.  **Almacenamiento de Resultados en HDFS:** El job ya lo hizo en `hdfs:///user/hadoop/output/fakestore_category_analysis`. Contendrá archivos como `part-r-00000`, `part-r-00001`, etc. y un `_SUCCESS`.

2.  **Exportación a CSV (un solo archivo) a S3:**
    *   **Opción 1: Usar `s3-dist-cp` (un step de EMR):** Ideal para copiar y concatenar.
        *   Añadan otro step de EMR después del job MapReduce:
            *   **Tipo de Step:** `Custom JAR`
            *   **Nombre:** `CopyResultsToS3`
            *   **JAR location:** `command-runner.jar`
            *   **Argumentos:**
                ```
                s3-dist-cp --src hdfs:///user/hadoop/output/fakestore_category_analysis --dest s3://su-bucket-nombre/proyecto-mr/output/results.csv --groupBy '.*(part-r-\d+).*' --targetSize 128 --outputCodec none
                ```
                Esto copia todos los `part-r-*` a un solo `results.csv` en S3. El `--groupBy` es para concatenar. `--outputCodec none` para que sea texto plano.
    *   **Opción 2: Manualmente desde el nodo maestro (si son pocos archivos):**
        *   SSH al nodo maestro.
        *   Copiar y concatenar de HDFS a local (en el master node):
            ```bash
            hdfs dfs -getmerge /user/hadoop/output/fakestore_category_analysis /tmp/category_results.txt
            ```
        *   Subir el archivo concatenado a S3:
            ```bash
            aws s3 cp /tmp/category_results.txt s3://su-bucket-nombre/proyecto-mr/output/category_results.csv
            ```
        *   **Formato del archivo `category_results.csv`:** MRJOB por defecto separa clave y valor con un TAB. El valor, si es una tupla, se representa como string `(val1, val2)`.
            Ejemplo de contenido de `category_results.csv`:
            ```
            "electronics"	[392.48166666666665, 6]
            "jewelery"	[51.375, 4]
            "men's clothing"	[41.73, 4]
            "women's clothing"	[26.485, 6]
            ```
            Las comillas alrededor de la clave pueden o no estar, dependiendo de la versión de MRJOB y Hadoop.

3.  **Desarrollo de la API (Flask):**
    Creen un archivo `api_server.py` localmente (no en EMR).

    ```python
    # api_server.py
    from flask import Flask, jsonify, render_template_string
    import csv
    import io # Para leer el archivo de S3 en memoria
    import boto3 # AWS SDK para Python
    import ast # Para convertir la representación string de la tupla a una tupla real

    app = Flask(__name__)

    # Configuración de S3 (ajusten según su bucket y archivo)
    S3_BUCKET_NAME = 'su-bucket-nombre' # ¡CAMBIAR ESTO!
    S3_RESULTS_KEY = 'proyecto-mr/output/category_results.csv' # ¡CAMBIAR ESTO!

    # HTML para una tabla simple
    HTML_TEMPLATE = """
    <!doctype html>
    <html>
    <head><title>Resultados Análisis de Productos</title></head>
    <body>
        <h1>Análisis de Productos por Categoría</h1>
        <table border="1">
            <thead>
                <tr>
                    <th>Categoría</th>
                    <th>Precio Promedio</th>
                    <th>Conteo de Productos</th>
                </tr>
            </thead>
            <tbody>
                {% for item in data %}
                <tr>
                    <td>{{ item.category }}</td>
                    <td>{{ "%.2f"|format(item.average_price) }}</td>
                    <td>{{ item.count }}</td>
                </tr>
                {% endfor %}
            </tbody>
        </table>
    </body>
    </html>
    """

    def get_data_from_s3():
        s3 = boto3.client('s3')
        try:
            obj = s3.get_object(Bucket=S3_BUCKET_NAME, Key=S3_RESULTS_KEY)
            content = obj['Body'].read().decode('utf-8')
            
            results = []
            # Usar io.StringIO para tratar el string como un archivo
            csv_file = io.StringIO(content)
            reader = csv.reader(csv_file, delimiter='\t') # MRJOB usa TAB como separador K-V
            
            for row in reader:
                if len(row) == 2:
                    category = row[0].strip('"') # Quitar comillas si existen
                    # El valor es una representación string de una tupla, e.g., "[392.48, 6]"
                    try:
                        # ast.literal_eval es más seguro que eval()
                        value_tuple = ast.literal_eval(row[1]) 
                        if isinstance(value_tuple, list) and len(value_tuple) == 2: # MRJOB podría usar listas
                             avg_price = float(value_tuple[0])
                             count = int(value_tuple[1])
                             results.append({
                                 'category': category,
                                 'average_price': avg_price,
                                 'count': count
                             })
                    except (ValueError, SyntaxError, TypeError):
                        print(f"Error procesando fila: {row}") # Log para depuración
                        continue # Saltar fila malformada
            return results
        except Exception as e:
            print(f"Error al obtener datos de S3: {e}")
            return None


    @app.route('/api/category_stats')
    def category_stats_json():
        data = get_data_from_s3()
        if data is not None:
            return jsonify(data)
        return jsonify({"error": "No se pudieron obtener los datos"}), 500

    @app.route('/view/category_stats')
    def category_stats_html():
        data = get_data_from_s3()
        if data is not None:
            return render_template_string(HTML_TEMPLATE, data=data)
        return "Error al cargar datos.", 500

    if __name__ == '__main__':
        # Asegúrense de tener configuradas las credenciales de AWS
        # (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN)
        # o un rol de IAM si ejecutan en EC2.
        app.run(debug=True, host='0.0.0.0', port=5001)
    ```
    *   **Instalación:** `pip install Flask boto3`
    *   **Ejecución:** `python api_server.py`. Luego abran `http://localhost:5001/view/category_stats` en su navegador.
    *   **Importante:** Esta API se ejecuta localmente y accede a S3. Para la entrega, esto es suficiente. Si quisieran desplegarla, necesitarían una instancia EC2 pequeña.

### 5. División del Trabajo y Colaboración (Equipo de 2)

*   **Estudiante 1 (Foco: Datos y MapReduce):**
    *   Responsable de la obtención y comprensión de los datos (Fake Store API).
    *   Desarrollo, prueba (local con MRJOB) y depuración del script MapReduce (`fakestore_analysis_mrjob.py`).
    *   Documentación de la lógica MapReduce.
*   **Estudiante 2 (Foco: Infraestructura y API):**
    *   Configuración y gestión del clúster EMR (lanzamiento, adición de steps).
    *   Manejo de S3 (buckets, carga de datos/scripts, descarga de resultados).
    *   Desarrollo de la API Flask (`api_server.py`) para servir los resultados.
    *   Scripts de carga/descarga si se automatizan (bash con AWS CLI).
*   **Ambos:**
    *   Planificación conjunta, revisión de código del compañero.
    *   Preparación del README.md y el video de sustentación.
    *   Pruebas E2E del flujo completo.
*   **Herramientas de Colaboración:**
    *   **Git y GitHub:** ¡Esencial!
        *   Creen un repositorio en GitHub.
        *   Ambos clonan el repositorio.
        *   Usen ramas (features branches) para desarrollar sus partes y luego hagan Pull Requests para fusionar a `main` o `develop`.
        *   **Estructura de Repositorio Sugerida:**
            ```
            /
            ├── .gitignore
            ├── README.md
            ├── data_examples/
            │   ├── input_sample.json      # Muestra pequeña del input
            │   └── output_sample.csv      # Muestra pequeña del output esperado
            ├── mr_job/
            │   └── fakestore_analysis_mrjob.py
            ├── api/
            │   ├── api_server.py
            │   └── templates/ (si usan plantillas más complejas)
            │   └── requirements_api.txt
            └── scripts/ (opcional, para scripts de ayuda)
                └── upload_to_s3.sh
            ```

### 6. Guía para los Entregables

#### Repositorio en GitHub

*   **Estructura de carpetas:** Ver arriba.
*   **README.md:**
    *   **Título del Proyecto y Miembros del Equipo.**
    *   **Descripción del Proyecto:** Breve resumen del objetivo.
    *   **Caso de Uso:** Expliquen qué datos analizaron y qué insights buscaron (el de Fake Store API).
    *   **Arquitectura:** Describan brevemente el flujo de datos y los componentes (S3, EMR, API). Un pequeño diagrama ASCII art sería genial.
    *   **Configuración del Entorno:**
        *   Requisitos (Python 3.x, pip, AWS CLI configurado).
        *   Cómo instalar dependencias (e.g., `pip install -r requirements_api.txt` para la API).
    *   **Instrucciones de Ejecución Paso a Paso:**
        1.  Cómo obtener los datos de entrada y subirlos a S3.
        2.  Cómo configurar y lanzar el clúster EMR (o proveer un `aws emr create-cluster` CLI command).
        3.  Cómo ejecutar el job MapReduce (el step de EMR con los argumentos exactos).
        4.  Cómo exportar/acceder a los resultados en S3.
        5.  Cómo ejecutar la API Flask localmente.
        6.  URLs de ejemplo para la API.
    *   **Resultados de Ejemplo:** Muestren un fragmento de los resultados obtenidos.

#### Video de Sustentación (máx. 10 minutos)

*   **Guion Sugerido:**
    1.  **Introducción (1 min):** Presentación del equipo, objetivo del proyecto.
    2.  **Datos Usados y Por Qué (1-2 min):**
        *   Fuente de datos (Fake Store API).
        *   Qué información específica se usó (categoría, precio).
        *   Por qué es interesante este análisis.
    3.  **Carga al Sistema (1-2 min):**
        *   Mostrar (capturas o demo rápida) cómo se subieron los datos a S3.
        *   Breve vistazo al clúster EMR (configuración básica si es relevante).
    4.  **Explicación Detallada del MapReduce (3-4 min):**
        *   Mostrar el código del Mapper: qué entra, qué procesa, qué sale.
        *   Mostrar el código del Reducer: qué entra, cómo agrega, qué sale.
        *   Explicar el flujo de datos entre Map y Reduce.
        *   Cómo se ejecutó en EMR (el step).
    5.  **Resultados Obtenidos (2 min):**
        *   Mostrar los archivos de salida en S3 (o HDFS si es más claro).
        *   Demostrar la API Flask funcionando, mostrando los resultados en el navegador.
        *   Interpretar brevemente los resultados.
    6.  **Conclusión y Aprendizajes (1 min):**
*   **Consejos:**
    *   Preparen y practiquen el guion.
    *   Usen capturas de pantalla y grabaciones de pantalla.
    *   Sean claros y concisos. La calidad del audio es importante.

### 7. Cronograma/Planificación Sugerido

Asumiendo que tienen unas 4-6 semanas para el proyecto (ajusten según su tiempo real hasta el 02 de junio):

*   **Semana 1: Planificación y Configuración**
    *   Entender a fondo los requisitos y esta guía.
    *   Elegir/confirmar el caso de uso (Fake Store API).
    *   Configurar AWS CLI, Git, GitHub repo.
    *   Familiarizarse con la consola de S3 y EMR.
    *   Obtener los datos de entrada y subirlos a S3.
*   **Semana 2-3: Desarrollo del MapReduce**
    *   Estudiante 1: Desarrollar el script MRJOB (`fakestore_analysis_mrjob.py`).
    *   Probarlo localmente con MRJOB (`python script.py input.json > output.txt`).
    *   Estudiante 2: Empezar a investigar cómo lanzar EMR y añadir steps.
*   **Semana 3-4: Integración con EMR y Salida**
    *   Lanzar un clúster EMR.
    *   Ejecutar el job MRJOB en EMR. Depurar logs de EMR/YARN.
    *   Implementar el step para copiar resultados de HDFS a S3 (o hacerlo manualmente).
*   **Semana 4-5: Desarrollo de la API y Pruebas E2E**
    *   Estudiante 2: Desarrollar la API Flask para leer de S3 y mostrar resultados.
    *   Probar todo el flujo de principio a fin.
*   **Semana 5-6: Documentación y Video**
    *   Redactar el README.md.
    *   Grabar y editar el video de sustentación.
    *   Revisión final de todos los entregables.

### 8. Consejos Adicionales, Buenas Prácticas y Posibles Dificultades

*   **Pruebas Locales de MRJOB:** Antes de gastar tiempo (y dinero) en EMR, prueben su script MRJOB localmente:
    ```bash
    # Asegúrense que products_lines.json está en el directorio actual o especifiquen la ruta
    python fakestore_analysis_mrjob.py products_lines.json > local_output.txt
    ```
    Inspeccionen `local_output.txt` para ver si la lógica es correcta.
*   **Gestión de Costos en AWS:**
    *   **¡APAGUEN LOS CLÚSTERES EMR CUANDO NO LOS USEN!** Usen "Terminate cluster" en EMR.
    *   Monitoreen sus costos en AWS Billing Dashboard.
    *   Usen la región de AWS más cercana o la que tenga mejores precios para EMR (consulten la documentación de precios de EMR).
*   **Errores Comunes:**
    *   **Permisos de IAM:** El rol del clúster EMR (`EMR_EC2_DefaultRole`) debe tener permisos para leer/escribir en los buckets S3 que usen.
    *   **Errores de Python en EMR:** Si el script funciona localmente pero falla en EMR, revisen los logs de los steps (stderr). Puede ser por versiones de Python, librerías faltantes (aunque MRJOB es bastante autocontenido), o rutas de S3 incorrectas.
    *   **Directorio de Salida HDFS ya existe:** Hadoop MapReduce no sobrescribe directorios de salida. Asegúrense que el directorio de salida en HDFS no exista antes de cada ejecución, o bórrenlo (`hdfs dfs -rm -r /user/hadoop/output/nombre_directorio`).
    *   **Formato de Datos Inconsistente:** Si el JSON de entrada no es válido o tiene campos faltantes, su mapper podría fallar. Usen `try-except` para manejar estas situaciones (como en el ejemplo).
*   **Optimización (Muy Básica): Combiners**
    *   Para nuestro caso de uso (promedio y conteo), un Combiner puede ayudar. Un Combiner es como un "mini-reducer" que se ejecuta en el nodo Map después de la fase Map. Reduce la cantidad de datos enviados por la red a los Reducers.
    *   En MRJOB, si la lógica del reducer es asociativa y conmutativa (como sumar precios y contar), a menudo pueden usar la misma función del reducer como combiner:
        ```python
        # En la clase MRAveragePricePerCategory
        def steps(self):
            return [
                MRStep(mapper=self.mapper_get_category_price,
                       combiner=self.reducer_calculate_avg_price_count, # Añadir esto
                       reducer=self.reducer_calculate_avg_price_count)
            ]
        ```
        Esto puede mejorar el rendimiento en datasets grandes.
*   **Archivos de Entrada Grandes:** Si el archivo de entrada es muy grande (muchos GB), HDFS lo dividirá en bloques y múltiples mappers trabajarán en paralelo. S3 también permite esto.
*   **Limpieza:** No olviden borrar los buckets de S3 (o al menos los datos) y terminar los clústeres EMR una vez finalizado el proyecto para evitar cargos.

¡Este es un proyecto muy gratificante! Tómenlo paso a paso, colaboren estrechamente y no duden en consultar la documentación de MRJOB, AWS EMR y Hadoop. ¡Mucho éxito!