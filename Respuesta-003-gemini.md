¡Perfecto! Enfocarnos en las preguntas 1 (Temperatura Máxima Promedio por Mes) y 2 (Precipitación Total por Mes) es un excelente plan. Podemos combinarlas en un solo job MapReduce.

Aquí tienes los archivos Python necesarios:

### 1. Archivos Python Necesarios

#### a. `preprocess_weather_data.py` (Ya proporcionado, pero lo incluyo para completitud)

Este script toma el JSON crudo de Open-Meteo y lo transforma en un archivo JSON Lines, donde cada línea es un registro diario.

```python
# preprocess_weather_data.py
import json
import sys
from datetime import datetime # Necesario para validar formato de fecha si se desea

def preprocess_open_meteo_json(input_filepath, output_filepath):
    with open(input_filepath, 'r') as f_in:
        data = json.load(f_in)

    latitude = data.get("latitude")
    longitude = data.get("longitude")
    timezone = data.get("timezone")
    elevation = data.get("elevation")

    daily_data = data.get("daily", {})
    times = daily_data.get("time", [])
    temps_max = daily_data.get("temperature_2m_max", [])
    precip_sum = daily_data.get("precipitation_sum", [])

    if not (len(times) == len(temps_max) == len(precip_sum)):
        print("Error: Los arrays de datos diarios no tienen la misma longitud.", file=sys.stderr)
        # Podríamos optar por procesar hasta el mínimo de las longitudes si se prefiere
        # min_len = min(len(times), len(temps_max), len(precip_sum))
        # O simplemente salir. Para este caso, es mejor que sean consistentes.
        return

    with open(output_filepath, 'w') as f_out:
        for i in range(len(times)):
            # Validar que los valores no sean None, si Open-Meteo pudiera devolverlos así
            # (aunque para datos históricos suele ser completo)
            current_temp = temps_max[i]
            current_precip = precip_sum[i]

            if current_temp is None or current_precip is None:
                print(f"Advertencia: Datos faltantes para la fecha {times[i]}. Saltando registro.", file=sys.stderr)
                continue # Saltar este registro si algún dato crucial falta

            daily_record = {
                "latitude": latitude,
                "longitude": longitude,
                "timezone": timezone,
                "elevation": elevation,
                "date": times[i],
                "temperature_2m_max": current_temp,
                "precipitation_sum": current_precip
            }
            f_out.write(json.dumps(daily_record) + '\n')
    
    print(f"Procesamiento completado. Registros escritos en {output_filepath}")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Uso: python preprocess_weather_data.py <archivo_entrada_raw.json> <archivo_salida_procesado.jsonl>")
        sys.exit(1)
    
    input_file = sys.argv[1]
    output_file = sys.argv[2]
    preprocess_open_meteo_json(input_file, output_file)
```

**Uso:**
1.  Guarda el JSON crudo de la URL de Open-Meteo como `open_meteo_raw_2023.json`.
2.  Ejecuta: `python preprocess_weather_data.py open_meteo_raw_2023.json open_meteo_processed_2023.jsonl`

#### b. `monthly_weather_stats_mrjob.py`

Este es el script MRJob para calcular la temperatura máxima promedio y la precipitación total por mes.

```python
# monthly_weather_stats_mrjob.py
from mrjob.job import MRJob
from mrjob.step import MRStep
import json
from datetime import datetime

class MRMonthlyWeatherStats(MRJob):

    def steps(self):
        return [
            MRStep(mapper=self.mapper_extract_monthly_data,
                   combiner=self.combiner_aggregate_partial_stats, # Opcional, pero bueno para rendimiento
                   reducer=self.reducer_calculate_final_stats)
        ]

    def mapper_extract_monthly_data(self, _, line):
        """
        Mapper: Lee cada registro diario (JSON por línea).
        Extrae el mes (YYYY-MM), la temperatura máxima y la precipitación.
        Emite: (YYYY-MM, (temp_max, 1, precip_sum))
        El '1' es para ayudar a contar el número de días para el promedio de temperatura.
        """
        try:
            record = json.loads(line)
            date_str = record.get('date')
            temp_max = record.get('temperature_2m_max')
            precip_sum = record.get('precipitation_sum')

            # Asegurarse de que los datos necesarios estén presentes y sean válidos
            if date_str and temp_max is not None and precip_sum is not None:
                # Intentar convertir a float para asegurar que son números
                temp_max_float = float(temp_max)
                precip_sum_float = float(precip_sum)
                
                # Extraer el mes en formato YYYY-MM
                month_year = datetime.strptime(date_str, '%Y-%m-%d').strftime('%Y-%m')
                
                yield month_year, (temp_max_float, 1, precip_sum_float)
        except (ValueError, TypeError, AttributeError) as e:
            # Contar errores o líneas malformadas si se desea
            self.increment_counter('mapper_errors', str(e.__class__.__name__), 1)
            # Ignorar líneas que no se pueden procesar
            pass

    def combiner_aggregate_partial_stats(self, month_year, values):
        """
        Combiner (Opcional): Realiza una agregación parcial en el nodo map.
        Suma las temperaturas, cuenta los registros y suma las precipitaciones.
        Emite: (YYYY-MM, (sum_temp_max, num_records, sum_precip))
        """
        sum_temp = 0.0
        num_records = 0
        sum_precip = 0.0
        
        for temp, count, precip in values:
            sum_temp += temp
            num_records += count
            sum_precip += precip
            
        yield month_year, (sum_temp, num_records, sum_precip)

    def reducer_calculate_final_stats(self, month_year, values):
        """
        Reducer: Recibe todos los valores (o valores pre-agregados por el combiner) para un mes.
        Calcula la temperatura máxima promedio y la precipitación total.
        Emite: (YYYY-MM, {"avg_max_temp": X, "total_precip": Y})
        """
        total_temp_sum = 0.0
        total_num_records = 0
        total_precip_sum = 0.0
        
        for temp_sum_or_val, num_records_or_one, precip_sum_or_val in values:
            total_temp_sum += temp_sum_or_val
            total_num_records += num_records_or_one
            total_precip_sum += precip_sum_or_val
            
        avg_temp_max = 0
        if total_num_records > 0:
            avg_temp_max = total_temp_sum / total_num_records
        
        # Usar un diccionario para la salida para que sea un JSON más legible
        # MRJob por defecto emitirá: "YYYY-MM" <TAB> '{"avg_max_temp": X, "total_precip": Y}'
        output_value = {
            "avg_max_temp": round(avg_temp_max, 2),
            "total_precip": round(total_precip_sum, 2)
        }
        yield month_year, output_value

if __name__ == '__main__':
    MRMonthlyWeatherStats.run()
```

**Consideraciones para el MRJob:**

*   **Manejo de Errores:** El mapper incluye un `try-except` para saltar líneas malformadas o con datos inesperados.
*   **Combiner:** He incluido un combiner. Es una buena práctica para jobs de agregación como este, ya que reduce la cantidad de datos transferidos entre mappers y reducers.
*   **Formato de Salida:** El reducer emite un diccionario como valor. Cuando MRJob escribe esto, la línea de salida será la clave (`YYYY-MM`), un tabulador, y luego la representación en string del diccionario (que es un JSON válido). Esto facilita el parseo en la API.

#### c. `api_server.py` (Adaptado para los nuevos resultados)

```python
# api_server.py
from flask import Flask, jsonify, render_template_string
import csv
import io
import boto3
import json # Para parsear el valor del resultado del MRJob

app = Flask(__name__)

S3_BUCKET_NAME = 'tu-bucket-eafit-st0263' # ¡¡¡CAMBIAR ESTO!!!
S3_RESULTS_KEY = 'proyecto-mr/output/weather_stats_results.csv' # ¡¡¡CAMBIAR ESTO!!!

HTML_TEMPLATE = """
<!doctype html>
<html>
<head><title>Estadísticas Climáticas Mensuales</title></head>
<body>
    <h1>Estadísticas Climáticas Mensuales (Lat: 6.25, Lon: -75.56)</h1>
    <table border="1">
        <thead>
            <tr>
                <th>Mes (Año-Mes)</th>
                <th>Temperatura Máx. Promedio (°C)</th>
                <th>Precipitación Total (mm)</th>
            </tr>
        </thead>
        <tbody>
            {% for item in data %}
            <tr>
                <td>{{ item.month_year }}</td>
                <td>{{ item.stats.avg_max_temp }}</td>
                <td>{{ item.stats.total_precip }}</td>
            </tr>
            {% endfor %}
        </tbody>
    </table>
    <p>Datos obtenidos de Open-Meteo, procesados con Hadoop MapReduce.</p>
</body>
</html>
"""

def get_data_from_s3():
    s3 = boto3.client('s3')
    try:
        obj = s3.get_object(Bucket=S3_BUCKET_NAME, Key=S3_RESULTS_KEY)
        # Los archivos de salida de MapReduce pueden no tener una extensión .csv
        # y MRJob separa clave y valor con TAB.
        # El valor es un string que representa un JSON.
        content = obj['Body'].read().decode('utf-8')
        
        results = []
        csv_file = io.StringIO(content)
        # Usamos csv.reader pero somos conscientes de que el segundo "campo" es un JSON string
        reader = csv.reader(csv_file, delimiter='\t') 
        
        for row in reader:
            if len(row) == 2:
                month_year = row[0].strip('"') # Quitar comillas si MRJob las añade
                stats_json_str = row[1]
                try:
                    # Parsear el string JSON del valor
                    stats_dict = json.loads(stats_json_str)
                    results.append({
                        'month_year': month_year,
                        'stats': stats_dict
                    })
                except json.JSONDecodeError:
                    print(f"Error al decodificar JSON para la fila: {row}")
                    continue # Saltar fila malformada
        
        # Opcional: Ordenar los resultados por mes si no vienen ordenados
        results.sort(key=lambda x: x['month_year'])
        return results
    except Exception as e:
        print(f"Error al obtener datos de S3: {e}")
        return None

@app.route('/api/weather_stats')
def weather_stats_json():
    data = get_data_from_s3()
    if data is not None:
        return jsonify(data)
    return jsonify({"error": "No se pudieron obtener los datos"}), 500

@app.route('/view/weather_stats')
def weather_stats_html():
    data = get_data_from_s3()
    if data is not None:
        return render_template_string(HTML_TEMPLATE, data=data)
    return "Error al cargar datos.", 500

if __name__ == '__main__':
    # Asegúrate de tener configuradas las credenciales de AWS
    # (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN si usas temporales)
    # o un rol de IAM si ejecutas en EC2/ECS/Lambda.
    # Para desarrollo local, AWS SDK buscará credenciales en ~/.aws/credentials o variables de entorno.
    app.run(debug=True, host='0.0.0.0', port=5002) # Puerto diferente para no chocar
```

**Consideraciones para la API:**

*   **Parseo de Resultados:** La API ahora espera que el valor de cada línea del archivo de resultados sea un string JSON. Usa `json.loads()` para convertirlo de nuevo a un diccionario Python.
*   **Ordenación:** He añadido una ordenación opcional por `month_year` al final de `get_data_from_s3()`, ya que la salida de MapReduce no garantiza el orden de las claves entre diferentes archivos de salida (si hubiera más de un reducer).

### 2. Configuración de S3

*   **Bloquear Acceso Público:** **Sí, mantenlo bloqueado por defecto.** Esta es una práctica de seguridad recomendada. Tu clúster EMR y tu script de API (si se ejecuta con las credenciales adecuadas o un rol de IAM) podrán acceder al bucket sin necesidad de que sea público.
    *   **Acceso de EMR:** El rol de servicio de EC2 que utiliza tu clúster EMR (generalmente `EMR_EC2_DefaultRole`) debe tener una política que le permita leer y escribir en tu bucket S3. Las políticas predeterminadas suelen cubrir esto para `s3:*` sobre `s3://aws-logs-${ACCOUNT_ID}-${REGION}/elasticmapreduce/` y a veces para otros buckets, pero es bueno verificarlo. Si creas un bucket nuevo, puede que necesites añadir explícitamente permisos para ese bucket al rol de EMR o usar políticas de bucket. La forma más sencilla es asegurar que el rol `EMR_EC2_DefaultRole` tenga la política `AmazonS3FullAccess` (aunque para producción se restringiría más) o una política personalizada que le dé acceso a `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` en `arn:aws:s3:::tu-bucket-eafit-st0263/*` y `arn:aws:s3:::tu-bucket-eafit-st0263`.
    *   **Acceso de la API Flask (boto3):** Cuando ejecutas la API localmente, `boto3` buscará credenciales de AWS en tu entorno (variables de entorno `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, o el archivo `~/.aws/credentials`). Estas credenciales deben pertenecer a un usuario IAM que tenga permisos para leer del bucket (`s3:GetObject` en el archivo de resultados).
*   **Otras Configuraciones (Default Suelen Estar Bien):**
    *   **Versionamiento:** Opcional. Podría ser útil si quieres mantener un historial de los archivos de entrada/salida, pero no es estrictamente necesario para este proyecto.
    *   **Cifrado:** Opcional. S3 ofrece cifrado del lado del servidor (SSE-S3, SSE-KMS). Para este proyecto, el cifrado por defecto (SSE-S3 si está habilitado a nivel de bucket) es suficiente.
    *   **Registro:** Opcional. Puedes habilitar el registro de acceso al bucket si necesitas auditar quién accede a qué.

**En resumen, para S3: la configuración por defecto con "Bloquear todo el acceso público" está bien. Solo asegúrate de que las entidades que necesitan acceder (EMR, tu usuario para la API) tengan los permisos IAM necesarios.**

### 3. Carga de Archivos a S3: ¿Interfaz de AWS vs. Script?

*   **Para un solo archivo pequeño, como el `open_meteo_processed_2023.jsonl` (que tendrá 365 líneas, unos pocos KB):**
    *   **Interfaz de AWS (Consola S3):** Es perfectamente aceptable y muy fácil. Simplemente navegas a tu bucket, a la carpeta `proyecto-mr/input/`, y haces clic en "Upload".
    *   **AWS CLI (Script):** `aws s3 cp open_meteo_processed_2023.jsonl s3://tu-bucket-eafit-st0263/proyecto-mr/input/`
        *   **Ventajas del Script/CLI:**
            *   **Reproducibilidad:** Si necesitas hacer esto varias veces o como parte de un flujo automatizado más grande, el script es mejor.
            *   **Integración:** Se puede integrar en scripts de shell más grandes.
            *   **Eficiencia para muchos archivos:** Si tuvieras muchos archivos de entrada (ej. datos de varios años, cada uno en su archivo), un script con un bucle o `aws s3 sync` sería mucho más eficiente que subirlos uno por uno por la interfaz.

**Recomendación para tu caso:**

*   **Para el archivo de datos `open_meteo_processed_2023.jsonl`:** Cualquiera de las dos formas está bien. Si es la primera vez, usar la **interfaz de AWS** te ayudará a familiarizarte con S3.
*   **Para los scripts (`.py`):** También puedes subirlos por la interfaz a la carpeta `proyecto-mr/scripts/`.
*   **Incluir en el README.md:** Documenta el método que usaste o proporciona el comando AWS CLI como opción para que sea reproducible.

Lo importante es que los archivos lleguen a las ubicaciones correctas en S3 para que el clúster EMR pueda acceder a ellos.

¡Con estos archivos y aclaraciones, están listos para empezar a implementar la parte de procesamiento y la API!