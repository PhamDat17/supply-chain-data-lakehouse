# %% [markdown]
# **Data Engineering Ingestion Pipeline**
# 
# - **Domain:** Global Supply Chain & Logistics
# 
# - **Description:** Fetches daily currency exchange rates (USD to VND) via REST API and streams the raw JSON payload directly into the local Azurite Blob Storage (Medallion Architecture - Bronze Layer).

# %% [markdown]
# Import necessary libraries

# %%
import os
import requests
import json
from datetime import datetime
from azure.storage.blob import BlobServiceClient

# %% [markdown]
# Create CurrencyIngestionPipeline class

# %%
class CurrencyIngestionPipeline:
    def __init__(self, base_currency="USD", target_currency="VND"):
        self.base_currency = base_currency
        self.target_currency = target_currency
        
        # Public standard connection string for local Azurite storage emulator
        self.connection_string = os.getenv(
            "AZURE_STORAGE_CONNECTION_STRING", 
            "UseDevelopmentStorage=true"
        )
        self.container_name = "supply-chain-lakehouse"
        
        # API Authentication - Secured via environment variables
        self.api_key = os.getenv("EXCHANGE_RATE_API_KEY", "YOUR_FALLBACK_API_KEY")
        self.api_url = f"https://v6.exchangerate-api.com/v6/{self.api_key}/latest/{self.base_currency}"

    def fetch_exchange_rates(self):
        """
        Executes an HTTP GET request to retrieve the latest exchange rate JSON payload. Handles network errors and API metadata validation.
        """
        try:
            print(f"[{datetime.now()}] INFO: Initiating API request for currency exchange rates...")
            response = requests.get(self.api_url, timeout=10)
            response.raise_for_status() # Automatically triggers exceptions for HTTP codes >= 400
            
            data = response.json()
            if data.get("result") == "success":
                print(f"[{datetime.now()}] INFO: External API data payload successfully retrieved.")
                return data
            else:
                raise ValueError(f"API Metadata returned a failure status: {data.get('error-type')}")
                
        except requests.exceptions.RequestException as e:
            print(f"[{datetime.now()}] ERROR: Network connection or API HTTP failure: {e}")
            return None
        except Exception as e:
            print(f"[{datetime.now()}] ERROR: An unexpected error occurred while fetching data: {e}")
            return None

    def upload_to_bronze_blob(self, data):
        """
        Connects to Azurite and uploads the raw JSON payload using a partitioned folder structure representing the enterprise data lake standard (Bronze Layer).
        """
        if not data:
            print(f"[{datetime.now()}] WARNING: Ingestion sequence aborted. Data payload is empty.")
            return
            
        current_date = datetime.now().strftime("%Y-%m-%d")
        
        # Partitioning by ingest_date to optimize future incremental loads and historical tracking
        blob_path = f"01-bronze/currency_rates/ingest_date={current_date}/raw_rate.json"
        
        try:
            print(f"[{datetime.now()}] INFO: Connecting to local Azurite Blob Storage Emulator...")
            blob_service_client = BlobServiceClient.from_connection_string(self.connection_string)
            blob_client = blob_service_client.get_blob_client(
                container=self.container_name, 
                blob=blob_path
            )
            
            print(f"[{datetime.now()}] INFO: Serializing payload and uploading blob to path: {blob_path}")
            json_string = json.dumps(data, ensure_ascii=False, indent=4)
            
            # upload_blob with overwrite=True ensures idempotency if the script runs multiple times a day
            blob_client.upload_blob(json_string, overwrite=True)
            print(f"[{datetime.now()}] SUCCESS: Raw currency exchange data successfully ingested into Bronze Layer.")
            
        except Exception as e:
            print(f"[{datetime.now()}] ERROR: Failed to stream JSON payload to Azurite storage: {e}")

# %% [markdown]
# Pipeline execution entrypoint

# %%
if __name__ == "__main__":
    os.environ["EXCHANGE_RATE_API_KEY"] = "56ef18ceb9e619573b65b96d"
    
    pipeline = CurrencyIngestionPipeline()
    raw_exchange_data = pipeline.fetch_exchange_rates()
    pipeline.upload_to_bronze_blob(raw_exchange_data)


