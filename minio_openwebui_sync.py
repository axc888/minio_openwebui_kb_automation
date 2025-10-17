"""
Airflow DAG for MinIO to OpenWebUI Knowledge Base Sync
Syncs files from MinIO bucket to OpenWebUI Knowledge Base automatically
"""

from __future__ import annotations

import os
import time
import requests
import logging
import tempfile
import boto3
import botocore.exceptions
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param, ParamsDict
from airflow.models import Variable

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Use Airflow Variables for tracking processed files
PROCESSED_FILES_VAR = "minio_openwebui_sync_processed_files"

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# ============================================================================
# FILE TRACKING FUNCTIONS
# ============================================================================

def get_processed_files():
    """Get list of processed files from Airflow Variables."""
    try:
        processed = Variable.get(PROCESSED_FILES_VAR, default_var={}, deserialize_json=True)
        return processed if isinstance(processed, dict) else {}
    except:
        return {}


def mark_file_as_processed(object_key: str, etag: str):
    """Mark a file as processed in Airflow Variables."""
    try:
        processed = get_processed_files()
        processed[object_key] = {
            'etag': etag,
            'processed_at': datetime.now().isoformat()
        }
        Variable.set(PROCESSED_FILES_VAR, processed, serialize_json=True)
        logger.info(f"✅ Marked as processed: {object_key}")
    except Exception as e:
        logger.error(f"❌ Error marking file as processed: {e}")


def scan_minio_bucket(client, bucket: str):
    """Scan MinIO bucket for files and return list of new/modified files."""
    try:
        processed_files = get_processed_files()
        new_files = []
        
        # List all objects in bucket
        response = client.list_objects_v2(Bucket=bucket)
        
        if 'Contents' not in response:
            logger.info(f"📭 No files found in bucket: {bucket}")
            return []
        
        for obj in response['Contents']:
            object_key = obj['Key']
            etag = obj['ETag'].strip('"')  # Remove quotes from ETag
            size_mb = obj['Size'] / (1024 * 1024)
            
            # Skip if already processed with same ETag
            if object_key in processed_files:
                if processed_files[object_key].get('etag') == etag:
                    logger.debug(f"⏭️ Skipping already processed file: {object_key}")
                    continue
                else:
                    logger.info(f"🔄 File modified, will reprocess: {object_key}")
            
            new_files.append({
                'key': object_key,
                'etag': etag,
                'size': obj['Size'],
                'size_mb': size_mb,
                'last_modified': obj['LastModified']
            })
        
        logger.info(f"📊 Found {len(new_files)} new/modified file(s) in bucket: {bucket}")
        return new_files
        
    except botocore.exceptions.ClientError as e:
        logger.error(f"❌ Error scanning MinIO bucket: {e}")
        return []
    except Exception as e:
        logger.error(f"❌ Unexpected error scanning bucket: {e}")
        return []


# ============================================================================
# MINIO FUNCTIONS
# ============================================================================

def init_s3_client(minio_endpoint, minio_access_key, minio_secret_key, minio_secure):
    """Initialize boto3 S3 client for MinIO."""
    try:
        endpoint_url = f"http{'s' if minio_secure else ''}://{minio_endpoint}"
        
        # Clear proxy settings
        os.environ.pop("HTTP_PROXY", None)
        os.environ.pop("http_proxy", None)
        os.environ.pop("HTTPS_PROXY", None)
        os.environ.pop("https_proxy", None)
        
        client = boto3.client(
            's3',
            aws_access_key_id=minio_access_key,
            aws_secret_access_key=minio_secret_key,
            endpoint_url=endpoint_url,
            use_ssl=minio_secure
        )
        
        logger.info(f"✅ S3 client initialized for endpoint: {endpoint_url}")
        return client
        
    except Exception as e:
        logger.error(f"❌ S3 client initialization failed: {e}")
        return None


def download_from_minio(client, object_key: str, bucket: str) -> str:
    """Download file from MinIO to temporary location and return path."""
    try:
        temp_dir = tempfile.mkdtemp()
        filename = os.path.basename(object_key)
        temp_path = os.path.join(temp_dir, filename)
        
        client.download_file(bucket, object_key, temp_path)
        logger.info(f"✅ Downloaded from MinIO: {object_key}")
        return temp_path
        
    except botocore.exceptions.ClientError as e:
        logger.error(f"❌ MinIO download failed for {object_key}: {e}")
        return None
    except Exception as e:
        logger.error(f"❌ Unexpected error downloading {object_key}: {e}")
        return None


# ============================================================================
# OPENWEBUI FUNCTIONS
# ============================================================================

def upload_file_to_webui(file_path: str, webui_url, openwebui_api_key, verify_ssl):
    """Upload file to OpenWebUI and return uploaded_file JSON response."""
    url = f"{webui_url}/api/v1/files/"
    headers = {
        "Authorization": f"Bearer {openwebui_api_key}",
        "Accept": "application/json"
    }

    try:
        with open(file_path, "rb") as f:
            files = {"file": (os.path.basename(file_path), f)}
            response = requests.post(url, headers=headers, files=files, timeout=300, verify=verify_ssl)

        if response.status_code == 200:
            uploaded_file = response.json()
            logger.info(f"✅ File uploaded to WebUI: {uploaded_file.get('id', 'Unknown ID')}")
            return uploaded_file
        else:
            logger.error(f"❌ WebUI upload failed {response.status_code}: {response.text}")
            return None
            
    except Exception as e:
        logger.error(f"❌ WebUI upload error: {e}")
        return None


def wait_until_processed(file_id: str, file_size_mb: float, webui_url, openwebui_api_key, 
                        verify_ssl, max_wait_time, poll_interval, max_poll_interval) -> bool:
    """Poll file status until it's processed or timeout."""
    url = f"{webui_url}/api/v1/files/{file_id}"
    headers = {"Authorization": f"Bearer {openwebui_api_key}"}

    start_time = time.time()
    attempt = 0
    current_poll_interval = poll_interval
    
    success_statuses = ["success", "completed", "ready", "processed"]
    failed_statuses = ["failed", "error", "cancelled"]
    
    while time.time() - start_time < max_wait_time:
        attempt += 1
        try:
            response = requests.get(url, headers=headers, verify=verify_ssl)
            if response.status_code == 200:
                file_info = response.json()
                status = file_info.get("data", {}).get("status") or file_info.get("status")
                
                logger.info(f"📊 File {file_id} status check #{attempt}: {status}")
                
                if status and status.lower() != "pending":
                    # Wait for metadata extraction
                    metadata_wait_time = min(60 + (file_size_mb * 60), 1800)
                    logger.info(f"⏱️ Waiting {metadata_wait_time}s for metadata extraction...")
                    time.sleep(metadata_wait_time)
                    
                    if status.lower() in success_statuses:
                        logger.info(f"✅ File {file_id} processed successfully with status: {status}")
                        return True
                    elif status.lower() in failed_statuses:
                        logger.error(f"❌ File {file_id} processing failed with status: {status}")
                        return False
                    else:
                        logger.warning(f"⚠️ File {file_id} has unknown status: {status}")
                        return False
            else:
                logger.warning(f"⚠️ Status check failed {response.status_code}: {response.text}")
                
        except Exception as e:
            logger.error(f"❌ Error checking file status: {e}")

        time.sleep(current_poll_interval)
        current_poll_interval = min(current_poll_interval * 1.5, max_poll_interval)

    logger.warning(f"⏰ File {file_id} not processed within {max_wait_time} seconds")
    return False


def add_file_to_knowledge(knowledge_id: str, file_id: str, webui_url, openwebui_api_key, verify_ssl):
    """Add file to knowledge base."""
    url = f'{webui_url}/api/v1/knowledge/{knowledge_id}/file/add'
    headers = {
        'Authorization': f'Bearer {openwebui_api_key}',
        'Content-Type': 'application/json'
    }
    data = {'file_id': file_id}
    
    try:
        response = requests.post(url, headers=headers, json=data, verify=verify_ssl)
        if response.status_code == 200:
            result = response.json()
            logger.info(f"✅ File added to knowledge base: {result}")
            return result
        else:
            logger.error(f"❌ Failed to add to knowledge base {response.status_code}: {response.text}")
            return None
            
    except Exception as e:
        logger.error(f"❌ Error adding to knowledge base: {e}")
        return None


# ============================================================================
# FILE PROCESSING FUNCTIONS
# ============================================================================

def process_minio_file(file_info: dict, s3_client, params):
    """Process a file from MinIO: download, upload to WebUI, wait for processing, add to knowledge base."""
    object_key = file_info['key']
    etag = file_info['etag']
    file_size_mb = file_info['size_mb']
    
    try:
        logger.info(f"🚀 Processing: {object_key} ({file_size_mb:.2f}MB)")
        
        # Step 1: Download from MinIO
        temp_file_path = download_from_minio(s3_client, object_key, params['minio_source_bucket'])
        if not temp_file_path:
            logger.error(f"❌ Failed to download: {object_key}")
            return False

        # Step 2: Upload to OpenWebUI
        uploaded_file = upload_file_to_webui(
            temp_file_path, 
            params['webui_url'], 
            params['openwebui_api_key'], 
            params['verify_ssl']
        )
        
        if not uploaded_file or "id" not in uploaded_file:
            logger.error(f"❌ Failed to upload to WebUI: {object_key}")
            # Cleanup temp file
            try:
                os.unlink(temp_file_path)
                os.rmdir(os.path.dirname(temp_file_path))
            except:
                pass
            return False

        file_id = uploaded_file["id"]
        
        # Step 3: Wait for file to be processed
        if wait_until_processed(
            file_id, 
            file_size_mb, 
            params['webui_url'],
            params['openwebui_api_key'], 
            params['verify_ssl'],
            params['max_wait_time'], 
            params['poll_interval'],
            params['max_poll_interval']
        ):
            # Step 4: Add to knowledge base
            knowledge_result = add_file_to_knowledge(
                params['knowledge_id'], 
                file_id,
                params['webui_url'],
                params['openwebui_api_key'],
                params['verify_ssl']
            )
            
            if knowledge_result:
                mark_file_as_processed(object_key, etag)
                logger.info(f"🎉 Successfully synced: {object_key}")
                
                # Cleanup temporary file
                try:
                    os.unlink(temp_file_path)
                    os.rmdir(os.path.dirname(temp_file_path))
                except:
                    pass
                    
                return True
            else:
                logger.error(f"❌ Failed to add {object_key} to knowledge base")
                return False
        else:
            logger.error(f"❌ File {object_key} processing timed out")
            return False

    except Exception as e:
        logger.error(f"❌ Error processing file {object_key}: {e}")
        return False


# ============================================================================
# MAIN DAG FUNCTION
# ============================================================================

def run_minio_openwebui_sync(
    minio_endpoint,
    minio_access_key,
    minio_secret_key,
    minio_source_bucket,
    minio_secure,
    webui_url,
    openwebui_api_key,
    knowledge_id,
    verify_ssl,
    max_wait_time,
    max_poll_interval,
    poll_interval,
    log_level,
):
    """Main function to sync files from MinIO bucket to OpenWebUI knowledge base."""
    
    # Set logging level
    logging.getLogger().setLevel(getattr(logging, log_level))
    
    logger.info(f"🚀 Starting MinIO to OpenWebUI sync...")
    logger.info(f"🗄️ MinIO endpoint: {minio_endpoint}")
    logger.info(f"🪣 Source bucket: {minio_source_bucket}")
    logger.info(f"🌐 WebUI URL: {webui_url}")
    logger.info(f"🧠 Knowledge ID: {knowledge_id}")
    
    # Validate required arguments
    if not openwebui_api_key or openwebui_api_key == 'sk-xxxxx':
        raise ValueError("❌ Valid OpenWebUI API key is required")

    # Initialize S3 client
    s3_client = init_s3_client(
        minio_endpoint,
        minio_access_key,
        minio_secret_key,
        minio_secure
    )
    
    if not s3_client:
        raise ValueError("❌ Failed to initialize S3 client")

    # Check if source bucket exists
    try:
        s3_client.head_bucket(Bucket=minio_source_bucket)
        logger.info(f"✅ Source bucket exists: {minio_source_bucket}")
    except botocore.exceptions.ClientError as e:
        error_code = int(e.response["Error"]["Code"])
        if error_code == 404:
            raise ValueError(f"❌ Source bucket does not exist: {minio_source_bucket}")
        else:
            raise
    
    # Prepare params dict
    params = {
        'minio_endpoint': minio_endpoint,
        'minio_access_key': minio_access_key,
        'minio_secret_key': minio_secret_key,
        'minio_source_bucket': minio_source_bucket,
        'minio_secure': minio_secure,
        'webui_url': webui_url,
        'openwebui_api_key': openwebui_api_key,
        'knowledge_id': knowledge_id,
        'verify_ssl': verify_ssl,
        'max_wait_time': max_wait_time,
        'max_poll_interval': max_poll_interval,
        'poll_interval': poll_interval,
        'log_level': log_level,
    }
    
    # Scan MinIO bucket for new/modified files
    new_files = scan_minio_bucket(s3_client, minio_source_bucket)
    
    if not new_files:
        logger.info("📭 No new files to sync")
        return
    
    # Process each file
    processed_count = 0
    failed_count = 0
    
    for file_info in new_files:
        logger.info(f"📄 Processing: {file_info['key']}")
        if process_minio_file(file_info, s3_client, params):
            processed_count += 1
        else:
            failed_count += 1
    
    logger.info(f"✅ Sync complete: {processed_count} succeeded, {failed_count} failed")


# ============================================================================
# AIRFLOW DAG DEFINITION
# ============================================================================

dag = DAG(
    dag_id='minio_openwebui_sync',
    default_args=default_args,
    description='Syncs files from MinIO bucket to OpenWebUI Knowledge Base',
    # schedule='*/10 * * * *',  # Run every 10 minutes
    schedule=None,  
    catchup=False,
    tags=['minio', 'openwebui', 'knowledge-base', 'sync', 's3', 'boto3'],
    params=ParamsDict(
        {
            # MinIO Configuration
            "minio_endpoint": Param(
                "10.96.1.221:9000",
                type="string",
                description="MinIO endpoint (e.g., 10.96.1.221:9000)",
            ),
            "minio_access_key": Param(
                "admin-io",
                type="string",
                description="MinIO access key",
            ),
            "minio_secret_key": Param(
                "MinIO$2K",
                type="string",
                description="MinIO secret key",
            ),
            "minio_source_bucket": Param(
                "hr-knowledgebase",
                type="string",
                description="Source MinIO bucket containing files to sync",
            ),
            "minio_secure": Param(
                False,
                type="boolean",
                description="Use HTTPS for MinIO connection",
            ),
            
            # OpenWebUI Configuration
            "webui_url": Param(
                "http://10.96.3.199:80",
                type="string",
                description="OpenWebUI URL (e.g., http://10.96.3.199:80)",
            ),
            "openwebui_api_key": Param(
                "sk-xxxxx",
                type="string",
                description="OpenWebUI API key for authentication",
            ),
            "knowledge_id": Param(
                "398fe5dd-4312-4445-a305-d6d996aa2a2c",
                type="string",
                description="Knowledge base ID in OpenWebUI (e.g., 398fe5dd-4312-4445-a305-d6d996aa2a2c)",
            ),
            
            # Connection Settings
            "verify_ssl": Param(
                False,
                type="boolean",
                description="Verify SSL certificates",
            ),
            
            # Timing Configuration
            "max_wait_time": Param(
                3600,
                type="integer",
                description="Maximum wait time for file processing (seconds)",
            ),
            "max_poll_interval": Param(
                900,
                type="integer",
                description="Maximum polling interval (seconds)",
            ),
            "poll_interval": Param(
                5,
                type="integer",
                description="Initial polling interval (seconds)",
            ),
            
            # Logging
            "log_level": Param(
                "INFO",
                type="string",
                enum=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
                description="Logging level",
            ),
        }
    ),
    render_template_as_native_obj=True,
    access_control={"All": {"DAGs": {"can_read", "can_edit", "can_delete"}}},
)

# Define the sync task
run_sync = PythonOperator(
    task_id='run_minio_openwebui_sync',
    python_callable=run_minio_openwebui_sync,
    op_args=[
        "{{ params.minio_endpoint }}",
        "{{ params.minio_access_key }}",
        "{{ params.minio_secret_key }}",
        "{{ params.minio_source_bucket }}",
        "{{ params.minio_secure }}",
        "{{ params.webui_url }}",
        "{{ params.openwebui_api_key }}",
        "{{ params.knowledge_id }}",
        "{{ params.verify_ssl }}",
        "{{ params.max_wait_time }}",
        "{{ params.max_poll_interval }}",
        "{{ params.poll_interval }}",
        "{{ params.log_level }}",
    ],
    dag=dag,
)

run_sync
