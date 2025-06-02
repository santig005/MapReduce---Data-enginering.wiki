Descripción
Este proyecto implementa una arquitectura batch basada en Hadoop para simular un flujo completo de procesamiento distribuido utilizando el modelo MapReduce. A través de este trabajo se experimentan todas las etapas esenciales del procesamiento de grandes volúmenes de datos: desde la obtención de datos, almacenamiento en HDFS, análisis con MapReduce y visualización de resultados mediante una API.

Objetivo
Comprender el funcionamiento de los sistemas distribuidos de almacenamiento y procesamiento batch, usando exclusivamente HDFS y MapReduce.

Etapas del proyecto
Obtención de datos
Fuente abierta descargada manualmente en formato CSV, JSON o texto plano.

Carga a HDFS
Los datos se cargan en el sistema distribuido (por ejemplo, Amazon EMR) usando scripts o manualmente.

Procesamiento con MapReduce
Implementado en Java o Python (MRJob). Se realiza al menos una operación de agregación, conteo, filtrado o análisis.

Visualización de resultados
Los resultados se almacenan en HDFS, se exportan a CSV y se exponen mediante una API sencilla desarrollada con Flask o FastAPI.

Estructura del repositorio
bash
Copiar
Editar
.
├── data/
│   ├── raw/                 # Datos originales descargados
│   └── processed/           # Resultados generados
├── hdfs_scripts/            # Scripts para carga en HDFS
├── mapreduce_jobs/          # Código MapReduce (Java o Python)
├── api/                     # Código de la API
├── README.md
└── requirements.txt         # Dependencias (si aplica)
Instrucciones de ejecución
Clonar el repositorio:

bash
Copiar
Editar
git clone https://github.com/usuario/repositorio-trabajo3.git
cd repositorio-trabajo3
Subir los datos a HDFS:

bash
Copiar
Editar
hdfs dfs -mkdir /data
hdfs dfs -put data/raw/archivo.csv /data/
Ejecutar el job MapReduce:

bash
Copiar
Editar
python mapreduce_jobs/job_analisis.py -r hadoop hdfs:///data/archivo.csv > resultados.txt
Iniciar la API:

bash
Copiar
Editar
cd api
uvicorn main:app --reload
Acceder a los resultados:

bash
Copiar
Editar
http://localhost:8000/resultados
Video de sustentación
[Enlace al video en YouTube o Google Drive]

Resultados
Se procesaron [cantidad de registros] provenientes de [fuente de datos utilizada].
Los resultados muestran [resumen de hallazgos importantes].

Fuentes de datos sugeridas
Open-Meteo: https://open-meteo.com/

Meteostat: https://dev.meteostat.net/

TransMilenio: https://datosabiertos.transmilenio.gov.co/

Superintendencia Financiera: https://www.superfinanciera.gov.co/

Ministerio de Salud: https://www.datos.gov.co/

FakeStoreAPI: https://fakestoreapi.com/

Autores
Nombre Apellido – correo@eafit.edu.co

Nombre Apellido – correo@eafit.edu.co