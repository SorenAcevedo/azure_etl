"""
Script ETL - Extracción, Transformación y Carga
Lee datos de una base de datos SQL Server y los guarda en Azure Data Lake Gen2 en formato Parquet
"""

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta
import logging
import os
import sys
from io import BytesIO
from config import ETLConfig

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_log.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class AzureETL:
    """Clase principal para el proceso ETL"""
    
    def __init__(self):
        """Inicializar el ETL con la configuración"""
        try:
            self.config = ETLConfig()
            self.config.validate_config()
            self.db_engine = self.config.get_db_engine()
            self.datalake_client = self.config.get_datalake_client()
            logger.info("ETL inicializado correctamente")
        except Exception as e:
            logger.error(f"Error al inicializar ETL: {e}")
            raise
    
    def extract_data(self, query, params=None):
        """
        Extraer datos de la base de datos
        
        Args:
            query (str): Consulta SQL a ejecutar
            params (dict): Parámetros para la consulta (opcional)
        
        Returns:
            pandas.DataFrame: Datos extraídos
        """
        try:
            logger.info("Iniciando extracción de datos...")
            logger.info(f"Ejecutando consulta: {query}")
            
            df = pd.read_sql_query(query, self.db_engine, params=params)
            
            logger.info(f"Datos extraídos exitosamente. Registros: {len(df)}, Columnas: {len(df.columns)}")
            logger.info(f"Columnas: {list(df.columns)}")
            
            return df
        
        except Exception as e:
            logger.error(f"Error en la extracción de datos: {e}")
            raise
    
    def transform_data(self, df):
        """
        Transformar los datos extraídos
        
        Args:
            df (pandas.DataFrame): DataFrame a transformar
        
        Returns:
            pandas.DataFrame: DataFrame transformado
        """
        try:
            logger.info("Iniciando transformación de datos...")
            
            # Ejemplo de transformaciones comunes
            
            # 1. Limpieza de datos
            logger.info("Limpiando datos nulos y duplicados...")
            initial_rows = len(df)
            df = df.dropna()  # Eliminar filas con valores nulos
            df = df.drop_duplicates()  # Eliminar duplicados
            logger.info(f"Filas eliminadas: {initial_rows - len(df)}")
            
            # 2. Transformación de tipos de datos
            logger.info("Optimizando tipos de datos...")
            for col in df.columns:
                if df[col].dtype == 'object':
                    # Intentar convertir a datetime si parece una fecha
                    if 'date' in col.lower() or 'time' in col.lower():
                        try:
                            df[col] = pd.to_datetime(df[col])
                            logger.info(f"Columna {col} convertida a datetime")
                        except:
                            pass
                    # Optimizar strings
                    else:
                        try:
                            df[col] = df[col].astype('category')
                            logger.info(f"Columna {col} convertida a category")
                        except:
                            pass
                elif df[col].dtype in ['int64', 'float64']:
                    # Optimizar tipos numéricos
                    if df[col].dtype == 'int64':
                        if df[col].min() >= 0:
                            if df[col].max() < 255:
                                df[col] = df[col].astype('uint8')
                            elif df[col].max() < 65535:
                                df[col] = df[col].astype('uint16')
                            elif df[col].max() < 4294967295:
                                df[col] = df[col].astype('uint32')
                        else:
                            if df[col].min() > -128 and df[col].max() < 127:
                                df[col] = df[col].astype('int8')
                            elif df[col].min() > -32768 and df[col].max() < 32767:
                                df[col] = df[col].astype('int16')
                            elif df[col].min() > -2147483648 and df[col].max() < 2147483647:
                                df[col] = df[col].astype('int32')
            
            # 3. Agregar columnas de metadatos
            df['etl_processed_date'] = datetime.now()
            df['etl_source'] = 'database'
            
            # 4. Ejemplo de transformación de negocio (personalizable)
            # Aquí puedes agregar lógica específica de tu negocio
            
            logger.info(f"Transformación completada. Registros finales: {len(df)}")
            return df
        
        except Exception as e:
            logger.error(f"Error en la transformación de datos: {e}")
            raise
    
    def load_to_datalake(self, df, file_name, partition_cols=None):
        """
        Cargar datos a Azure Data Lake Gen2 en formato Parquet
        
        Args:
            df (pandas.DataFrame): DataFrame a cargar
            file_name (str): Nombre del archivo (sin extensión)
            partition_cols (list): Columnas para particionar (opcional)
        
        Returns:
            str: Ruta del archivo cargado
        """
        try:
            logger.info("Iniciando carga a Azure Data Lake Gen2...")
            
            # Generar nombre de archivo con timestamp
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            parquet_file_name = f"{file_name}_{timestamp}.parquet"
            
            # Convertir DataFrame a Parquet en memoria
            buffer = BytesIO()
            
            if partition_cols and all(col in df.columns for col in partition_cols):
                # Crear tabla Parquet con particiones
                table = pa.Table.from_pandas(df)
                pq.write_table(table, buffer, partition_cols=partition_cols)
                logger.info(f"Archivo creado con particiones: {partition_cols}")
            else:
                # Crear archivo Parquet sin particiones
                df.to_parquet(buffer, engine='pyarrow', index=False)
                logger.info("Archivo creado sin particiones")
            
            buffer.seek(0)
            
            # Obtener cliente del filesystem
            file_system_client = self.datalake_client.get_file_system_client(
                file_system=self.config.container_name
            )
            
            # Crear directorio si no existe
            directory_client = file_system_client.get_directory_client(
                self.config.directory_path
            )
            
            try:
                directory_client.create_directory()
            except Exception:
                # El directorio ya existe
                pass
            
            # Subir archivo
            file_path = f"{self.config.directory_path}/{parquet_file_name}"
            file_client = file_system_client.get_file_client(file_path)
            
            file_client.upload_data(
                buffer.getvalue(),
                overwrite=True
            )
            
            logger.info(f"Archivo cargado exitosamente: {file_path}")
            logger.info(f"Tamaño del archivo: {len(buffer.getvalue())} bytes")
            
            return file_path
        
        except Exception as e:
            logger.error(f"Error al cargar datos a Data Lake: {e}")
            raise
    
    def run_etl(self, query, file_name, params=None, partition_cols=None):
        """
        Ejecutar el proceso ETL completo
        
        Args:
            query (str): Consulta SQL para extraer datos
            file_name (str): Nombre base del archivo de destino
            params (dict): Parámetros para la consulta (opcional)
            partition_cols (list): Columnas para particionar (opcional)
        
        Returns:
            str: Ruta del archivo cargado
        """
        try:
            start_time = datetime.now()
            logger.info(f"Iniciando proceso ETL completo - {start_time}")
            
            # Extract
            df = self.extract_data(query, params)
            
            # Transform
            df_transformed = self.transform_data(df)
            
            # Load
            file_path = self.load_to_datalake(df_transformed, file_name, partition_cols)
            
            end_time = datetime.now()
            duration = end_time - start_time
            
            logger.info(f"Proceso ETL completado exitosamente - {end_time}")
            logger.info(f"Duración total: {duration}")
            logger.info(f"Registros procesados: {len(df_transformed)}")
            logger.info(f"Archivo guardado: {file_path}")
            
            return file_path
        
        except Exception as e:
            logger.error(f"Error en el proceso ETL: {e}")
            raise

def main():
    """Función principal para ejecutar ejemplos de ETL"""
    try:
        # Crear instancia del ETL
        etl = AzureETL()
        
        # Ejemplo 1: ETL básico
        logger.info("=== Ejecutando ETL de ejemplo ===")
        
        # Consulta de ejemplo (ajusta según tu base de datos)
        sample_query = """
        SELECT TOP 1000
            id,
            nombre,
            email,
            fecha_creacion,
            activo,
            riesgo_crediticio,
            categoria
        FROM usuarios
        WHERE fecha_creacion >= ?
        """
        
        # Parámetros de ejemplo
        fecha_desde = datetime.now() - timedelta(days=30)
        params = [fecha_desde]
        
        # Ejecutar ETL
        result_path = etl.run_etl(
            query=sample_query,
            file_name="usuarios_monthly",
            params=params,
            partition_cols=['categoria']  # Particionar por categoría
        )
        
        logger.info(f"ETL completado. Archivo disponible en: {result_path}")
        
        # Ejemplo 2: ETL de datos agregados
        logger.info("=== Ejecutando ETL de datos agregados ===")
        
        aggregate_query = """
        SELECT 
            categoria,
            COUNT(*) as total_usuarios,
            COUNT(CASE WHEN activo = 1 THEN 1 END) as usuarios_activos,
            AVG(DATEDIFF(day, fecha_creacion, GETDATE())) as antiguedad_promedio,
            FORMAT(fecha_creacion, 'yyyy-MM') as mes_creacion
        FROM usuarios
        GROUP BY categoria, FORMAT(fecha_creacion, 'yyyy-MM')
        ORDER BY mes_creacion DESC
        """
        
        result_path_agg = etl.run_etl(
            query=aggregate_query,
            file_name="usuarios_agregados",
            partition_cols=['categoria', 'mes_creacion']
        )
        
        logger.info(f"ETL agregado completado. Archivo disponible en: {result_path_agg}")
        
    except Exception as e:
        logger.error(f"Error en la ejecución principal: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()