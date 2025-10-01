"""
Módulo de configuración para el ETL
Maneja las conexiones a la base de datos y Azure Data Lake Gen2
"""

import os
from dotenv import load_dotenv
from sqlalchemy import create_engine
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import DefaultAzureCredential
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class ETLConfig:
    """Clase para manejar la configuración del ETL"""
    
    def __init__(self):
        # Cargar variables de entorno
        load_dotenv()
        
        # Configuración de base de datos
        self.db_server = os.getenv('DB_SERVER')
        self.db_database = os.getenv('DB_DATABASE')
        self.db_username = os.getenv('DB_USERNAME')
        self.db_password = os.getenv('DB_PASSWORD')
        self.db_driver = os.getenv('DB_DRIVER', 'ODBC Driver 17 for SQL Server')
        
        # Configuración de Azure Data Lake
        self.storage_account_name = os.getenv('AZURE_STORAGE_ACCOUNT_NAME')
        self.storage_account_key = os.getenv('AZURE_STORAGE_ACCOUNT_KEY')
        self.container_name = os.getenv('AZURE_CONTAINER_NAME', 'datalake')
        self.directory_path = os.getenv('AZURE_DIRECTORY_PATH', 'raw-data')
        
        # Configuración de Service Principal (opcional)
        self.client_id = os.getenv('AZURE_CLIENT_ID')
        self.client_secret = os.getenv('AZURE_CLIENT_SECRET')
        self.tenant_id = os.getenv('AZURE_TENANT_ID')
    
    def get_db_connection_string(self):
        """Genera la cadena de conexión para SQL Server"""
        if not all([self.db_server, self.db_database, self.db_username, self.db_password]):
            raise ValueError("Faltan parámetros de conexión a la base de datos")
        
        connection_string = (
            f"mssql+pyodbc://{self.db_username}:{self.db_password}@"
            f"{self.db_server}/{self.db_database}?driver={self.db_driver.replace(' ', '+')}"
        )
        return connection_string
    
    def get_db_engine(self):
        """Crea y retorna el engine de SQLAlchemy"""
        try:
            engine = create_engine(self.get_db_connection_string())
            logger.info("Conexión a base de datos establecida correctamente")
            return engine
        except Exception as e:
            logger.error(f"Error al conectar con la base de datos: {e}")
            raise
    
    def get_datalake_client(self):
        """Crea y retorna el cliente de Azure Data Lake Gen2"""
        try:
            if self.storage_account_key:
                # Autenticación con Storage Account Key
                service_client = DataLakeServiceClient(
                    account_url=f"https://{self.storage_account_name}.dfs.core.windows.net",
                    credential=self.storage_account_key
                )
            elif all([self.client_id, self.client_secret, self.tenant_id]):
                # Autenticación con Service Principal
                credential = DefaultAzureCredential()
                service_client = DataLakeServiceClient(
                    account_url=f"https://{self.storage_account_name}.dfs.core.windows.net",
                    credential=credential
                )
            else:
                raise ValueError("Se requiere Storage Account Key o Service Principal para autenticación")
            
            logger.info("Cliente de Azure Data Lake Gen2 creado correctamente")
            return service_client
        except Exception as e:
            logger.error(f"Error al crear cliente de Azure Data Lake: {e}")
            raise
    
    def validate_config(self):
        """Valida que todas las configuraciones necesarias estén presentes"""
        errors = []
        
        # Validar configuración de BD
        if not self.db_server:
            errors.append("DB_SERVER no está configurado")
        if not self.db_database:
            errors.append("DB_DATABASE no está configurado")
        if not self.db_username:
            errors.append("DB_USERNAME no está configurado")
        if not self.db_password:
            errors.append("DB_PASSWORD no está configurado")
        
        # Validar configuración de Azure
        if not self.storage_account_name:
            errors.append("AZURE_STORAGE_ACCOUNT_NAME no está configurado")
        
        if not self.storage_account_key and not all([self.client_id, self.client_secret, self.tenant_id]):
            errors.append("Se requiere AZURE_STORAGE_ACCOUNT_KEY o configuración completa de Service Principal")
        
        if errors:
            raise ValueError("Errores de configuración: " + "; ".join(errors))
        
        logger.info("Configuración validada correctamente")
        return True