"""
Full flow simulation - runs the entire Peppol integration locally
Simulates orchestrator and recursive processing without HTTP calls
"""

import os
import pandas as pd
from io import StringIO
import logging
import time
import re
from util_functions import (
    load_input_data, 
    get_storage_clients, 
    transform_input, 
    get_peppol_info, 
    save_transformed_data
)

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# =============================================================================
# ENVIRONMENT VARIABLES - CONFIGURE THESE
# =============================================================================
os.environ['useConnectionString'] = 'True'  # Set to 'True' if using connection string
os.environ['ContainerConnectionString'] = ''#'DefaultEndpointsProtocol=https;AccountName=saintegr8uatpeppol;AccountKey=ptOQb8rr29p5mmaPFmVsQhWxL7hcDMh4oTrCkw/QyjtlwThaahQDU9YTjjlJpb3G6iuL3DfFVDNY+AStnPqf9Q==;EndpointSuffix=core.windows.net'
os.environ['ContainerName'] = 'ctintegr8uatpeppol'
# os.environ['StorageAccountURL'] = 'https://YOUR_STORAGE_ACCOUNT.blob.core.windows.net'  # Only needed if useConnectionString = 'False'

# =============================================================================
# SIMULATION PARAMETERS
# =============================================================================
LEGAL_ENTITY = 'BE01'
ENV_TYPE = 'TEST'  # 'TEST' or 'LIVE'
TIMEOUT_SECONDS = 20  # Simulated timeout (shorter for testing)
MAX_RECURSION_DEPTH = 100  # Safety limit

# =============================================================================
# SIMULATED FUNCTIONS
# =============================================================================

def simulate_orchestrator(legal_entity, env_type):
    """
    Simulates PeppolIDIntegrationOrchestrator
    Loads data from storage and initiates processing
    """
    logging.info(f"=== ORCHESTRATOR START ===")
    logging.info(f"Legal Entity: {legal_entity}, Environment Type: {env_type}")
    
    try:
        # Load storage client
        use_connection_string = (os.getenv('useConnectionString') == 'True')
        container_client = get_storage_clients(connection_string=use_connection_string)
        logging.info("Container client loaded")
        
        # Load input data from blob storage
        df_customer, df_registration = load_input_data(container_client, legal_entity)
        
        if any(df is None for df in [df_customer, df_registration]):
            logging.error("One or more input files are missing.")
            return False
        
        # Transform input data
        df_transformed = transform_input(df_customer, df_registration)
        logging.info(f"Transformed data: {len(df_transformed)} rows")
        
        # Instead of HTTP call, directly invoke the processing function
        logging.info("Initiating processing (simulated)...")
        simulate_processing(df_transformed, legal_entity, env_type, recursion_depth=0)
        
        logging.info("=== ORCHESTRATOR COMPLETE ===")
        return True
        
    except Exception as e:
        logging.error(f"Orchestrator failed: {str(e)}")
        return False


def simulate_processing(df_input, legal_entity, env_type, recursion_depth=0):
    """
    Simulates PeppolIDIntegration function
    Processes data with timeout and recursive calls
    """
    if recursion_depth >= MAX_RECURSION_DEPTH:
        logging.warning(f"Max recursion depth reached ({MAX_RECURSION_DEPTH}). Stopping.")
        return
    
    logging.info(f"=== PROCESSING START (Depth: {recursion_depth}) ===")
    logging.info(f"Received {len(df_input)} rows to process")
    
    try:
        # Load configuration
        use_connection_string = (os.getenv('useConnectionString') == 'True')
        container_client = get_storage_clients(connection_string=use_connection_string)
        
        # Initialize result tracking
        results = []
        start_time = time.time()
        processed_count = 0
        
        # Process rows one by one with timeout check
        for idx, row in df_input.iterrows():
            # Check timeout every row
            if time.time() - start_time > TIMEOUT_SECONDS:
                logging.warning(f"Timeout reached after processing {processed_count} rows. "
                              f"{len(df_input) - processed_count} rows remaining.")
                break
            
            og_vat = row["TAXNUMBER"]
            logging.info(f'Processing VAT {processed_count + 1}/{len(df_input)}: {og_vat}')
            
            # Get Peppol info
            peppol_type, peppol_id = get_peppol_info(og_vat, env_type)
            if peppol_type == "" or peppol_id == "":
                peppol_type, peppol_id = get_peppol_info(re.sub(r"\D", "", og_vat), env_type)
            
            # Add results if found
            if peppol_type != "" and peppol_id != "":
                results.append([
                    "CustTable", "AccountNum", row["CUSTOMERACCOUNT"], 
                    "CustomerEndpoint", legal_entity, peppol_id
                ])
                results.append([
                    "CustTable", "AccountNum", row["CUSTOMERACCOUNT"], 
                    "CustomerEndpointType", legal_entity, peppol_type
                ])
            
            processed_count += 1
        
        # Save processed results to blob storage
        if results:
            columns = ["TABLENAME","TABLEFIELDNAME","TABLEFIELDVALUE","TYPE","TABLEDATAAREAID","VALUE"]
            df_results = pd.DataFrame(results, columns=columns)
            save_transformed_data(container_client, df_results, legal_entity)
            logging.info(f"Saved {len(df_results)} result rows to blob storage")
        
        # Check if there are remaining rows to process
        remaining_rows = len(df_input) - processed_count
        if remaining_rows > 0:
            logging.info(f"Re-invoking function for {remaining_rows} remaining rows (simulated)")
            
            # Get remaining DataFrame
            df_remaining = df_input.iloc[processed_count:]
            
            # Simulate recursive call (instead of HTTP POST)
            logging.info(f"--- Recursive call {recursion_depth + 1} ---")
            simulate_processing(df_remaining, legal_entity, env_type, recursion_depth + 1)
        else:
            logging.info("All rows processed successfully")
        
        logging.info(f"=== PROCESSING COMPLETE (Depth: {recursion_depth}) ===")
        
    except Exception as e:
        logging.error(f"Error in processing (depth {recursion_depth}): {str(e)}")


def simulate_get_files(legal_entity):
    """
    Simulates PeppolIDIntegrationGetFiles
    Retrieves and consolidates all processed files from blob storage
    """
    logging.info(f"=== GET FILES START ===")
    logging.info(f"Legal Entity: {legal_entity}")
    
    try:
        use_connection_string = (os.getenv('useConnectionString') == 'True')
        container_client = get_storage_clients(connection_string=use_connection_string)
        logging.info("Container client loaded")
        
        df_full = pd.DataFrame(columns=["TABLENAME","TABLEFIELDNAME","TABLEFIELDVALUE","TYPE","TABLEDATAAREAID","VALUE"])
        blob_count = 0
        
        for blob in container_client.list_blobs(name_starts_with=f'peppol_id/{legal_entity}/'):
            logging.info(f"Found blob: {blob.name}")
            blob_count += 1
            
            blob_client = container_client.get_blob_client(blob)
            stream = blob_client.download_blob()
            df_blob = pd.read_csv(StringIO(stream.content_as_text()), sep=';')
            df_full = pd.concat([df_full, df_blob], ignore_index=True)
            
            # Optionally delete after reading (uncomment to enable)
            # blob_client.delete_blob()
            # logging.info(f"Deleted blob: {blob.name}")
        
        logging.info(f"Retrieved {len(df_full)} total rows from {blob_count} blobs")
        logging.info(f"=== GET FILES COMPLETE ===")
        
        return df_full
        
    except Exception as e:
        logging.error(f"Error in get_files: {str(e)}")
        return None


# =============================================================================
# MAIN EXECUTION
# =============================================================================

def main():
    """
    Main simulation flow
    """
    print("\n" + "="*80)
    print("PEPPOL INTEGRATION - FULL FLOW SIMULATION")
    print("="*80 + "\n")
    
    # Run orchestrator (loads data, transforms, and processes with recursive calls)
    print("\n--- Running Full Orchestration and Processing ---")
    success = simulate_orchestrator(LEGAL_ENTITY, ENV_TYPE)
    
    if not success:
        print("\n❌ Orchestrator failed. Exiting.")
        return
    
    print("\n✅ Orchestrator and processing completed successfully")
    print("\n💡 Check your blob storage for saved results in: peppol_id/{}/".format(LEGAL_ENTITY))
    print("💡 Use simulate_get_files() separately if you want to retrieve and consolidate results")
    
    print("\n" + "="*80)
    print("SIMULATION COMPLETE")
    print("="*80 + "\n")


if __name__ == "__main__":
    main()
